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

import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.FunctionVolatility;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.MarkJoinSlotReference;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.Udf;
import org.apache.doris.nereids.trees.expressions.functions.agg.AIAgg;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.agg.ArrayAgg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.GroupConcat;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.MaxBy;
import org.apache.doris.nereids.trees.expressions.functions.agg.MinBy;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.agg.TopNArray;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIGenerate;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Random;
import org.apache.doris.nereids.trees.expressions.functions.udf.JavaUdf;
import org.apache.doris.nereids.trees.expressions.functions.window.RowNumber;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * The correlated aggregation of an EXISTS, IN or scalar subquery can only be pushed into the group
 * by of the aggregate when the correlated predicate is an equality and the aggregate has a group by:
 * then the inner rows of one outer row are exactly one group of the aggregate. Otherwise the
 * aggregation of one outer row cannot be represented by a group of the inner side, and the rule has
 * to build the aggregation on the outer side:
 *
 *   Apply(EXISTS, correlationSlot=[x])
 *     +-- L
 *     +-- Filter(having)                     // may hold for an empty input
 *          +-- Aggregate(group by [] or [r2], count(*))
 *               +-- Filter(correlated predicate(r1 < x))
 *                    +-- R
 */
class UnCorrelatedApplyAggregateFilterTest {

    /** the name of the column which marks the rows which the rewrite keeps for an empty domain */
    private static final String CORRELATION_MATCH_MARKER = "$correlation_match_marker";

    @Test
    public void testNonEqualityCorrelatedPredicateWithHaving() {
        Plan rewritten = rewrite(LessThan::new, false, new BigIntLiteral(2),
                LogicalApply.SubQueryType.EXITS_SUBQUERY);
        // the domain of an outer row is the union of several groups, so the aggregation has to be
        // computed for the correlation key of every outer row
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the outer rows must be filtered by the aggregation result");
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.INNER_JOIN),
                "the domain of an outer row has to be joined with its correlation key");
        Assertions.assertFalse(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_OUTER_JOIN),
                "a grouped aggregate returns no row for an empty correlated domain");
    }

    @Test
    public void testGlobalAggregateHavingWhichHoldsForEmptyInput() {
        Plan rewritten = rewrite(EqualTo::new, true, new BigIntLiteral(0),
                LogicalApply.SubQueryType.EXITS_SUBQUERY);
        // a global aggregate returns a row for the outer rows without any matching inner row, so the
        // aggregation has to keep such rows and count(*) must not count them as an input
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the outer rows must be filtered by the aggregation result");
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_OUTER_JOIN),
                "the empty correlated domain has to be kept");
        Assertions.assertTrue(containsCompensatedCount(rewritten),
                "count(*) must not count the row which is kept for an empty correlated domain");
    }

    @Test
    public void testEqualityGroupedAggregateKeepsPlan() {
        // equality + group by: the domain of an outer row is exactly one group, keep the original rewrite
        Plan rewritten = rewrite(EqualTo::new, false, new BigIntLiteral(2),
                LogicalApply.SubQueryType.EXITS_SUBQUERY);
        Assertions.assertTrue(rewritten instanceof LogicalApply);
    }

    @Test
    public void testGlobalAggregateHavingWhichIsFalseForEmptyInputKeepsPlan() {
        // the row of an empty input is filtered out by the having clause, keep the original rewrite
        Plan rewritten = rewrite(EqualTo::new, true, new BigIntLiteral(2),
                LogicalApply.SubQueryType.EXITS_SUBQUERY);
        Assertions.assertTrue(rewritten instanceof LogicalApply);
    }

    @Test
    public void testScalarSubqueryWithANonEqualityCorrelationIsAggregatedOnOuter() {
        // the left outer join which ScalarApplyToJoin builds pairs the outer row with the groups of
        // the inner side whose key is the value of the outer row, which the aggregation of the
        // correlated domain of the outer row is not as soon as the correlated predicate is not an
        // equality; the aggregation is built on the outer side instead, and the join keeps an outer
        // row which has no row in the aggregation (whose value is null)
        Plan rewritten = rewrite(LessThan::new, true, null, LogicalApply.SubQueryType.SCALAR_SUBQUERY);
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty(),
                "the scalar apply is replaced by the join which pairs an outer row with its aggregation");
        LogicalJoin<?, ?> pairing = joinWhichPairsTheOuterRowsWithTheirKey(rewritten);
        Assertions.assertEquals(JoinType.LEFT_OUTER_JOIN, pairing.getJoinType(),
                "the outer rows whose aggregation has no row have to be kept");
        Assertions.assertTrue(containsCompensatedCount(rewritten),
                "count(*) must not count the row which is kept for an empty correlated domain");
    }

    @Test
    public void testScalarSubqueryWithANullSafeEqualityCorrelationIsAggregatedOnOuter() {
        // r1 <=> x is an equality whose domain contains the inner rows of the null key, which the
        // condition of the left outer join of ScalarApplyToJoin cannot express (it admits a plain
        // equality alone), so the aggregation of the domain is built on the outer side as well
        Plan rewritten = rewrite(NullSafeEqual::new, true, null, LogicalApply.SubQueryType.SCALAR_SUBQUERY);
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        Assertions.assertEquals(JoinType.LEFT_OUTER_JOIN,
                joinWhichPairsTheOuterRowsWithTheirKey(rewritten).getJoinType());
    }

    @Test
    public void testScalarSubqueryWithAnEqualityCorrelationKeepsPlan() {
        // the rows of the domain of an outer row are exactly one group of the inner side, so the left
        // outer join of ScalarApplyToJoin reproduces the aggregation of the domain of the outer row
        // and the aggregation stays on the inner side
        Plan rewritten = rewrite(EqualTo::new, true, null, LogicalApply.SubQueryType.SCALAR_SUBQUERY);
        Assertions.assertTrue(rewritten instanceof LogicalApply);
    }

    /**
     * the join which pairs every outer row with the aggregation of its own correlation key: the
     * rewrite returns it as the root of the rewritten plan, and its conditions are the null safe
     * equalities between the outer rows and the keys of the aggregation
     */
    private static LogicalJoin<?, ?> joinWhichPairsTheOuterRowsWithTheirKey(Plan plan) {
        Assertions.assertTrue(plan instanceof LogicalJoin,
                "the rewrite has to return the join which pairs an outer row with its aggregation");
        LogicalJoin<?, ?> pairing = (LogicalJoin<?, ?>) plan;
        Assertions.assertTrue(pairing.getOtherJoinConjuncts().stream()
                        .anyMatch(conjunct -> conjunct instanceof NullSafeEqual),
                "the join has to pair an outer row with the key of its own aggregation");
        return pairing;
    }

    @Test
    public void testHavingPredicateWhichReferencesTheOuterQuery() {
        // a predicate of the HAVING clause which references the outer query was moved into the apply by
        // the rule which pulls the correlated predicates up, it decides on the aggregation of the whole
        // domain of an outer row, the empty domain included
        assertCorrelatedHavingEvaluatedOnAggregatedOuter(rewriteWithCorrelatedHaving(false, false));
    }

    @Test
    public void testHavingPredicateWhichReferencesTheOuterQueryUnderProjection() {
        // the analyzer can leave the projection of the select list of the subquery above the aggregate,
        // the subquery has to be rewritten through that projection
        assertCorrelatedHavingEvaluatedOnAggregatedOuter(rewriteWithCorrelatedHaving(true, false));
    }

    @Test
    public void testHavingPredicateWhichReferencesTheOuterQueryWithRemainingHavingPredicate() {
        // a predicate of the HAVING clause which does not reference the outer query stays below the
        // projection of the subquery, it has to be evaluated on the aggregation as well
        Plan rewritten = rewriteWithCorrelatedHaving(true, true);
        Plan right = assertCorrelatedHavingEvaluatedOnAggregatedOuter(rewritten);
        Assertions.assertEquals(2, havingConjunctsAboveAggregate(right).size(),
                "both predicates of the HAVING clause have to be kept");
    }

    private static Plan assertCorrelatedHavingEvaluatedOnAggregatedOuter(Plan rewritten) {
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the outer rows must be filtered by the aggregation result");
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_OUTER_JOIN),
                "the empty correlated domain has to be kept");
        Assertions.assertTrue(containsCompensatedCount(rewritten),
                "count(*) must not count the row which is kept for an empty correlated domain");
        Plan right = joins.stream()
                .filter(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN)
                .findFirst().get().right();
        Plan below = right;
        while (!(below instanceof LogicalAggregate)) {
            below = below.child(0);
        }
        LogicalAggregate<?> aggregate = (LogicalAggregate<?>) below;
        Assertions.assertTrue(havingConjunctsAboveAggregate(right).stream()
                        .flatMap(conjunct -> conjunct.getInputSlots().stream())
                        .allMatch(slot -> aggregate.getOutput().contains(slot)),
                "the HAVING predicates have to use the correlation key of the aggregated outer rows");
        assertJoinConditionsResolvable(rewritten);
        return right;
    }

    /** whether every input of a condition of a join of the plan is produced by one of its children */
    private static void assertJoinConditionsResolvable(Plan plan) {
        for (LogicalJoin<?, ?> join : plan.<LogicalJoin>collectToList(LogicalJoin.class::isInstance)) {
            List<Slot> available = new ArrayList<>(join.left().getOutput());
            available.addAll(join.right().getOutput());
            for (Expression condition : join.getOtherJoinConjuncts()) {
                Assertions.assertTrue(available.containsAll(condition.getInputSlots()),
                        "the condition " + condition + " has to be resolvable by the children of the join");
            }
        }
    }

    /** the predicates of the nodes which sit above the aggregate of the rewritten subquery */
    private static List<Expression> havingConjunctsAboveAggregate(Plan right) {
        List<Expression> conjuncts = new ArrayList<>();
        Plan below = right;
        while (!(below instanceof LogicalAggregate)) {
            if (below instanceof LogicalFilter) {
                conjuncts.addAll(((LogicalFilter<?>) below).getConjuncts());
            }
            below = below.child(0);
        }
        return conjuncts;
    }

    @Test
    public void testFilterAboveTheHavingClauseIsKept() {
        Plan rewritten = rewriteWithFilterAboveHaving(
                count -> new Add(count, new BigIntLiteral(1)));
        // the filter above the HAVING clause reads the projection of the select list, so it has to
        // survive the rewrite with that projection
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN));
        Plan right = joins.stream().filter(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN)
                .findFirst().get().right();
        Assertions.assertTrue(havingConjunctsAboveAggregate(right).stream()
                        .flatMap(conjunct -> conjunct.getInputSlots().stream())
                        .anyMatch(slot -> "c2".equals(slot.getName())),
                "the filter above the HAVING clause has to be kept");
        Assertions.assertTrue(right.collectToList(LogicalProject.class::isInstance).stream()
                        .flatMap(plan -> ((LogicalProject<?>) plan).getProjects().stream())
                        .anyMatch(project -> "c2".equals(project.getName())),
                "the projection of the select list has to be kept");
        assertJoinConditionsResolvable(rewritten);
    }

    @Test
    public void testFilterOverAVolatileAliasAboveTheHavingClauseIsRejected() {
        // the filter above the HAVING clause reads a volatile column of the projection of the select
        // list: two outer rows with the same correlation key would share its evaluation
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteWithFilterAboveHaving(count -> new Random()));
    }

    @Test
    public void testFilterOverAVolatileUdfAboveTheHavingClauseIsRejected() {
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteWithFilterAboveHaving(count -> javaUdf(count, FunctionVolatility.VOLATILE)));
    }

    @Test
    public void testFilterOverARepeatableUdfAboveTheHavingClauseIsAccepted() {
        for (FunctionVolatility volatility : ImmutableList.of(
                FunctionVolatility.IMMUTABLE, FunctionVolatility.STABLE)) {
            Plan rewritten = rewriteWithFilterAboveHaving(count -> javaUdf(count, volatility));
            Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
            Assertions.assertTrue(rewritten.<LogicalJoin>collectToList(LogicalJoin.class::isInstance)
                    .stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN));
        }
    }

    @Test
    public void testAFilterAboveTheHavingClauseWithoutAProjectionIsKept() {
        // The filter above the HAVING clause reads the output of the aggregation itself (the plan
        // holds no projection above the aggregation), so it is the only node above the aggregation
        // which decides on the rows of the subquery: the check which sees the filters above the
        // HAVING clause alone has to keep it (see hasFilterAboveHavingFilter)
        Plan rewritten = rewriteWithFiltersAboveTheHavingClause(
                slot -> new LessThan(slot, new BigIntLiteral(10)));
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the EXISTS subquery has to be rewritten");
        Plan right = joins.stream().filter(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN)
                .findFirst().get().right();
        Assertions.assertTrue(havingConjunctsAboveAggregate(right).stream()
                        .anyMatch(conjunct -> conjunct instanceof LessThan),
                "the filter above the HAVING clause has to be kept");
        assertJoinConditionsResolvable(rewritten);
    }

    @Test
    public void testTwoFiltersAboveTheHavingClauseKeepTheNodesAboveTheAggregation() {
        // Filter(count(*) < 10) - Filter(count(*) > -10) - Filter(count(*) = 0) - Aggregate: the
        // HAVING clause of the subquery is the deepest filter above the aggregation, so both filters
        // above it are filters which the plan keeps above the HAVING clause, whichever number of
        // them sits between the apply and that clause (see hasFilterAboveHavingFilter)
        Plan rewritten = rewriteWithFiltersAboveTheHavingClause(
                slot -> new LessThan(slot, new BigIntLiteral(10)),
                slot -> new GreaterThan(slot, new BigIntLiteral(-10)));
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the EXISTS subquery has to be rewritten");
        Plan right = joins.stream().filter(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN)
                .findFirst().get().right();
        Assertions.assertEquals(3, havingConjunctsAboveAggregate(right).size(),
                "the HAVING clause and both filters above it have to be kept");
        assertJoinConditionsResolvable(rewritten);
    }

    @Test
    public void testAVolatileFilterAboveTheHavingClauseWithoutAProjectionIsRejected() {
        // A volatile predicate above the HAVING clause of a global aggregation is reported: the
        // aggregation of the subquery computes the row of an empty correlated domain (the count 0 of
        // the count(*) here), so the predicate is evaluated on that row as well, while the outer rows
        // whose correlation keys are equal share the evaluation of the predicate in the rewrite
        Assertions.assertThrows(AnalysisException.class, () -> rewriteWithFiltersAboveTheHavingClause(
                slot -> new LessThan(new Random(), new DoubleLiteral(0.5))));
    }

    @Test
    public void testAVolatileFilterAboveTheHavingClauseOfAGroupedSubqueryIsRejected() {
        // The rewrite of the inner side groups the inner rows by the correlation key, so the outer
        // rows whose keys are equal share the evaluation of every node of the subquery: the volatile
        // filter above the HAVING clause would be evaluated once for all of them, while the original
        // subquery evaluates it once for every outer row. The filter above the HAVING clause is the
        // only node above the aggregation here (the select list of the subquery carries the grouping
        // column alone), so reporting the filters above the HAVING clause is what makes the rewrite
        // report this subquery instead of building a plan which shares the evaluation of the filter
        Assertions.assertThrows(AnalysisException.class,
                UnCorrelatedApplyAggregateFilterTest::rewriteGroupedSubqueryWithAVolatileFilterAboveTheHavingClause);
    }

    @Test
    public void testHavingWhichRejectsTheNullOfSumKeepsThePlan() {
        Alias sum = new Alias(new Sum(new BigIntLiteral(1)), "s");
        // sum returns null for an empty input, so sum(...) is not null rejects the row of the
        // empty correlated domain: the original rewrite is still equivalent and has to be kept
        Plan rewritten = rewriteWithGlobalAggregate(sum, slot -> new Not(new IsNull(sum.toSlot())), null);
        Assertions.assertTrue(rewritten instanceof LogicalApply);
    }

    @Test
    public void testRejectingConjunctDominatesAnUnknownConjunctOfTheHaving() {
        Alias array = new Alias(new ArrayAgg(new BigIntLiteral(1)), "a");
        Alias count = new Alias(new Count(), "c");
        // the value of array_agg for an empty input is unknown for this rewrite, but the other
        // conjunct rejects the row of the empty input, so the original rewrite is still equivalent
        Plan rewritten = rewriteWithGlobalAggregate(ImmutableList.of(array, count),
                slot -> new And(new Not(new IsNull(array.toSlot())),
                        new EqualTo(count.toSlot(), new BigIntLiteral(999))), null, null);
        Assertions.assertTrue(rewritten instanceof LogicalApply);
    }

    /**
     * build the plan of
     *
     *     L exists (select x.c from (select count(*) c, c2 from R where r1 = x having count(*) = 0)
     *         x where x.c2 < 0)
     *
     * where c2 is the expression which the parameter builds (a volatile expression, a deterministic
     * one or a UDF), and apply the rule.
     */
    private Plan rewriteWithFilterAboveHaving(Function<Slot, Expression> aboveTheHaving) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> agg =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), where);
        LogicalFilter<LogicalAggregate<LogicalFilter<LogicalOlapScan>>> having = new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(count.toSlot(), new BigIntLiteral(0))), agg);
        Alias projected = new Alias(aboveTheHaving.apply(count.toSlot()), "c2");
        Plan projection = new LogicalProject<>(ImmutableList.of(count.toSlot(), projected), having);
        Plan filterAboveHaving = new LogicalFilter<>(
                ImmutableSet.of(new LessThan(projected.toSlot(), new BigIntLiteral(0))), projection);
        LogicalApply<LogicalOlapScan, Plan> apply =
                new LogicalApply<>(ImmutableList.of(x), LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                        Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                        left, filterAboveHaving);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     L exists (select 1 from (select count(*) c from R where r1 = x having count(*) = 0) x
     *         where &lt;the expressions which the parameters build&gt;)
     *
     * whose aggregation is not wrapped by a projection (the projection of the select list only
     * carries the count of the aggregation through, so it is merged into the nodes above it), so the
     * filters above the HAVING clause of the subquery are the nodes above the aggregation which
     * decide on its rows (see hasFilterAboveHavingFilter), and apply the rule.
     */
    @SafeVarargs
    private static Plan rewriteWithFiltersAboveTheHavingClause(Function<Slot, Expression>... aboveTheHaving) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> agg =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), where);
        Plan having = new LogicalFilter<>(ImmutableSet.of(new EqualTo(count.toSlot(), new BigIntLiteral(0))), agg);
        for (Function<Slot, Expression> above : aboveTheHaving) {
            having = new LogicalFilter<>(ImmutableSet.of(above.apply(count.toSlot())), having);
        }
        LogicalApply<LogicalOlapScan, Plan> apply =
                new LogicalApply<>(ImmutableList.of(x), LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                        Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                        left, having);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     L exists (select 1 from (select g from R where r1 = x group by g having count(*) > 0) x
     *         where random() &lt; 0.5)
     *
     * whose aggregation is grouped (so the rewrite of the inner side is equivalent as long as the
     * filter above the HAVING clause is not volatile) and whose select list carries the grouping
     * column of the aggregation alone (so the plan holds no projection above the aggregation), and
     * apply the rule.
     */
    private static Plan rewriteGroupedSubqueryWithAVolatileFilterAboveTheHavingClause() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> agg =
                new LogicalAggregate<>(ImmutableList.of(r2), ImmutableList.of(r2, count), where);
        Plan having = new LogicalFilter<>(ImmutableSet.of(new GreaterThan(count.toSlot(), new BigIntLiteral(0))), agg);
        Plan volatileFilter = new LogicalFilter<>(
                ImmutableSet.of(new LessThan(new Random(), new DoubleLiteral(0.5))), having);
        LogicalApply<LogicalOlapScan, Plan> apply =
                new LogicalApply<>(ImmutableList.of(x), LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                        Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                        left, volatileFilter);
        return applyTheRule(apply);
    }

    /** a UDF whose volatility makes it a volatile expression for the planner */
    private static JavaUdf javaUdf(Expression argument, FunctionVolatility volatility) {
        return new JavaUdf("java_fn", 1, "db1", org.apache.doris.catalog.Function.BinaryType.JAVA_UDF,
                FunctionSignature.ret(IntegerType.INSTANCE).args(IntegerType.INSTANCE),
                NullableMode.ALWAYS_NULLABLE, volatility,
                Udf.createVolatileIdentity(volatility),
                null, "evaluate", null, null, "", false, 360, argument);
    }

    /** apply the rule which matches an apply on top of a filtered aggregation to the given plan */
    private static Plan applyTheRule(LogicalApply<?, ?> apply) {
        return applyTheRule(apply, MemoTestUtils.createStatementContext(new ConnectContext(), ""));
    }

    private static Plan applyTheRule(LogicalApply<?, ?> apply, StatementContext statementContext) {
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        List<Plan> transformed = rule.transform(apply, MemoTestUtils.createCascadesContext(statementContext, apply));
        Assertions.assertEquals(1, transformed.size());
        return transformed.get(0);
    }

    private static boolean containsCompensatedCount(Plan plan) {
        List<LogicalAggregate> aggregates = plan.collectToList(LogicalAggregate.class::isInstance);
        for (LogicalAggregate<?> aggregate : aggregates) {
            for (NamedExpression output : aggregate.getOutputExpressions()) {
                for (Count count : ExpressionUtils.<Count>collectAll(ImmutableList.of(output),
                        Count.class::isInstance)) {
                    if (!count.isCountStar()) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /** whether the argument of an aggregate of the given type is guarded by a condition */
    private static boolean containsGuardedAggregate(Plan plan, Class<? extends AggregateFunction> aggClass) {
        List<LogicalAggregate> aggregates = plan.collectToList(LogicalAggregate.class::isInstance);
        for (LogicalAggregate<?> aggregate : aggregates) {
            for (NamedExpression output : aggregate.getOutputExpressions()) {
                for (AggregateFunction function : ExpressionUtils.<AggregateFunction>collectAll(
                        ImmutableList.of(output), aggClass::isInstance)) {
                    if (function.arity() == 1 && function.child(0) instanceof If) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /** whether the plan aggregates a distinct count which keeps its argument guarded */
    private static boolean containsGuardedDistinctCount(Plan plan) {
        List<LogicalAggregate> aggregates = plan.collectToList(LogicalAggregate.class::isInstance);
        for (LogicalAggregate<?> aggregate : aggregates) {
            for (NamedExpression output : aggregate.getOutputExpressions()) {
                for (Count count : ExpressionUtils.<Count>collectAll(ImmutableList.of(output),
                        Count.class::isInstance)) {
                    if (count.isDistinct() && count.arity() == 1 && count.child(0) instanceof If) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /** whether a predicate which only references the outer row is evaluated on the aggregation */
    private static boolean hasHavingPredicateAboveAggregate(Plan plan) {
        List<LogicalFilter> filters = plan.collectToList(LogicalFilter.class::isInstance);
        for (LogicalFilter<?> filter : filters) {
            if (!(filter.child() instanceof LogicalAggregate)) {
                continue;
            }
            for (Expression conjunct : filter.getConjuncts()) {
                if (conjunct instanceof EqualTo && ((EqualTo) conjunct).right() instanceof BigIntLiteral) {
                    return true;
                }
            }
        }
        return false;
    }

    /** whether such a predicate was pushed into a condition of a join instead */
    private static boolean hasJoinConjunctWithLiteral(Plan plan) {
        List<LogicalJoin> joins = plan.collectToList(LogicalJoin.class::isInstance);
        for (LogicalJoin<?, ?> join : joins) {
            for (Expression conjunct : join.getOtherJoinConjuncts()) {
                if (conjunct instanceof EqualTo && ((EqualTo) conjunct).right() instanceof BigIntLiteral) {
                    return true;
                }
            }
        }
        return false;
    }

    @Test
    public void testSumOfTheEmptyCorrelatedDomainDoesNotSeeTheKeptRow() {
        Alias sum = new Alias(new Sum(new BigIntLiteral(1)), "s");
        Plan rewritten = rewriteWithGlobalAggregate(sum, slot -> new IsNull(sum.toSlot()), null);
        // the row which is kept for an empty correlated domain may not be an input of sum: an empty
        // input returns null, while the kept row would evaluate the argument of sum
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_OUTER_JOIN),
                "the empty correlated domain has to be kept");
        Assertions.assertTrue(containsGuardedAggregate(rewritten, Sum.class),
                "the argument of sum must be null for the row which is kept for an empty domain");
    }

    @Test
    public void testDistinctCountOfALiteralKeepsItsDistinctFlag() {
        Alias count = new Alias(new Count(true, new BigIntLiteral(1)), "c");
        Plan rewritten = rewriteWithGlobalAggregate(count, null,
                slot -> new EqualTo(count.toSlot(), slot));
        // two matching inner rows count as one value, so the distinct flag and the argument of the
        // count have to be kept: only the argument is guarded by the marker
        Assertions.assertTrue(containsGuardedDistinctCount(rewritten),
                "count(distinct 1) must keep its distinct flag and its guarded argument");
    }

    @Test
    public void testHavingPredicateWhichReferencesTheOuterRowOnly() {
        Alias count = new Alias(new Count(), "c");
        Plan rewritten = rewriteWithGlobalAggregate(count, null,
                slot -> new EqualTo(slot, new BigIntLiteral(1)));
        // the predicate decides whether the row of the aggregation survives, so it has to be
        // evaluated above the aggregation instead of filtering the domain of the outer row
        Assertions.assertTrue(hasHavingPredicateAboveAggregate(rewritten),
                "the predicate has to be evaluated on the aggregation");
        Assertions.assertFalse(hasJoinConjunctWithLiteral(rewritten),
                "the predicate may not become a condition of the join of the domain");
    }

    @Test
    public void testVolatileOutputWhichDoesNotFeedTheCorrelationIsAccepted() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        Alias random = new Alias(new Random(), "r");
        LogicalProject<LogicalOlapScan> outer = new LogicalProject<>(ImmutableList.of(x, random), left);
        // the volatile column decorates the output of the outer query only: the subquery does not
        // reference it and it is not a correlation key, so duplicating it cannot change the result
        Plan rewritten = rewriteWithOuter(outer, ImmutableList.of(x));
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the outer rows must be filtered by the aggregation result");
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_OUTER_JOIN),
                "the empty correlated domain has to be kept");
        Assertions.assertTrue(containsCompensatedCount(rewritten),
                "count(*) must not count the row which is kept for an empty correlated domain");
    }

    @Test
    public void testVolatileCorrelationKeyIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Alias random = new Alias(new Random(), "k");
        LogicalProject<LogicalOlapScan> outer = new LogicalProject<>(ImmutableList.of(random), left);
        // the value of the correlation key changes between the two evaluations, so the key of the
        // copied plan would not match the value of the outer row
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteWithOuter(outer, ImmutableList.of(random.toSlot())));
    }

    @Test
    public void testTiedWindowCorrelationKeyIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        // row_number() over () ties every row of t1: the two evaluations of the outer plan are free
        // to number the tied rows differently, so the rn of an outer row is not necessarily one of
        // the values which the copy of the plan computes for that row
        Alias rowNumber = new Alias(new WindowExpression(new RowNumber(), ImmutableList.of(),
                ImmutableList.of()), "rn");
        LogicalProject<LogicalOlapScan> outer = new LogicalProject<>(ImmutableList.of(rowNumber), left);
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteWithOuter(outer, ImmutableList.of(rowNumber.toSlot())));
    }

    @Test
    public void testTiedWindowNodeCorrelationKeyIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        // the query of the user builds the outer plan with a LogicalWindow node, whose output the
        // correlation key reads: the window ties every row of t1 (it reads no order keys), so the
        // copy of the plan is free to number the tied rows differently
        Alias rowNumber = new Alias(new WindowExpression(new RowNumber(), ImmutableList.of(),
                ImmutableList.of()), "rn");
        LogicalWindow<LogicalOlapScan> window = new LogicalWindow<>(ImmutableList.of(rowNumber), left);
        LogicalProject<LogicalWindow<LogicalOlapScan>> outer = new LogicalProject<>(
                ImmutableList.of(rowNumber.toSlot()), window);
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteWithOuter(outer, ImmutableList.of(rowNumber.toSlot())));
    }

    @Test
    public void testTiedWindowWhichDoesNotFeedTheCorrelationKeyIsAccepted() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        Alias rowNumber = new Alias(new WindowExpression(new RowNumber(), ImmutableList.of(),
                ImmutableList.of()), "rn");
        LogicalWindow<LogicalOlapScan> window = new LogicalWindow<>(ImmutableList.of(rowNumber), left);
        LogicalProject<LogicalWindow<LogicalOlapScan>> outer = new LogicalProject<>(
                ImmutableList.of(x, rowNumber.toSlot()), window);
        // the window only decorates the output of the outer query: the copy of the plan may number
        // the tied rows differently, but the rewrite reads the correlation keys of the plan alone
        Plan rewritten = rewriteWithOuter(outer, ImmutableList.of(x));
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the outer rows must be filtered by the aggregation result");
    }

    @Test
    public void testAnyValueCorrelationKeyIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        // any_value returns the value of an arbitrary row of its group: the two evaluations of the
        // outer plan are free to pick different rows, so the copied key may not be the key of the
        // outer row again
        Alias anyValue = new Alias(new AnyValue(x), "av");
        LogicalAggregate<LogicalOlapScan> outer = new LogicalAggregate<>(ImmutableList.of(),
                ImmutableList.of(anyValue), left);
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteWithOuter(outer, ImmutableList.of(anyValue.toSlot())));
    }

    @Test
    public void testTiedMinMaxByCorrelationKeysAreRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot key = left.getOutput().get(0);
        for (AggregateFunction function : ImmutableList.of(
                new MinBy(key, new BigIntLiteral(0)), new MaxBy(key, new BigIntLiteral(0)))) {
            Alias value = new Alias(function, "k");
            Plan outer = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(value), left);
            Assertions.assertThrows(AnalysisException.class,
                    () -> rewriteWithOuter(outer, ImmutableList.of(value.toSlot())));
        }
    }

    @Test
    public void testGroupConcatCorrelationKeyIsRejected() {
        LogicalOlapScan scan = PlanConstructor.newLogicalOlapScan(0, "texts", 1);
        Alias concat = new Alias(new GroupConcat(scan.getOutput().get(1)), "k");
        Plan outer = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(concat), scan);
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteWithOuter(outer, ImmutableList.of(concat.toSlot())));
    }

    @Test
    public void testProjectedAiInValueIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "o", 1);
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "i", 1);
        Slot key = left.getOutput().get(0);
        Plan where = new LogicalFilter<>(ImmutableSet.of(new LessThan(right.getOutput().get(0), key)), right);
        Alias max = new Alias(new Max(right.getOutput().get(1)), "v");
        Plan aggregate = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(max), where);
        Alias ai = new Alias(new AIGenerate(new VarcharLiteral("resource"), max.toSlot()), "ai");
        Plan project = new LogicalProject<>(ImmutableList.of(ai), aggregate);
        LogicalApply<?, ?> apply = new LogicalApply<>(ImmutableList.of(key),
                LogicalApply.SubQueryType.IN_SUBQUERY, false, Optional.of(left.getOutput().get(1)), Optional.empty(),
                Optional.empty(), Optional.empty(), false, false, left, project);
        Assertions.assertThrows(AnalysisException.class, () -> applyTheRule(apply));
    }

    @Test
    public void testAiAggregateCorrelationKeyIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "texts", 1);
        Alias summary = new Alias(new AIAgg(new VarcharLiteral("resource"),
                left.getOutput().get(1), new VarcharLiteral("Summarize")), "k");
        Plan outer = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(summary), left);
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "empty_i", 1);
        Plan where = new LogicalFilter<>(ImmutableSet.of(
                new EqualTo(right.getOutput().get(1), summary.toSlot())), right);
        Alias count = new Alias(new Count(), "c");
        Plan aggregate = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), where);
        Plan having = new LogicalFilter<>(ImmutableSet.of(new EqualTo(count.toSlot(), new BigIntLiteral(0))),
                aggregate);
        LogicalApply<?, ?> apply = new LogicalApply<>(ImmutableList.of(summary.toSlot()),
                LogicalApply.SubQueryType.EXITS_SUBQUERY, false, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), false, false, outer, having);
        // AIAgg is not a VolatileExpression, but copying the summary key is unsafe.
        Assertions.assertThrows(AnalysisException.class, () -> applyTheRule(apply));
    }

    @Test
    public void testObservableAiAggregateUnderScalarWrapperIsRejected() {
        // The grouped aggregate is not guarded with a synthetic NULL input. The only reason to
        // reject this plan is that the observable AI value cannot be shared between outer rows.
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteScalarWithSensitiveOutput(slot -> new AIAgg(new VarcharLiteral("resource"),
                        new VarcharLiteral("text"), new VarcharLiteral("Summarize")), true));
    }

    @Test
    public void testDeclaredUdfVolatilityOfOuterCorrelationKey() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot key = left.getOutput().get(0);
        Alias volatileKey = new Alias(javaUdf(key, FunctionVolatility.VOLATILE), "k");
        Plan volatileOuter = new LogicalProject<>(ImmutableList.of(volatileKey), left);
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteWithOuter(volatileOuter, ImmutableList.of(volatileKey.toSlot())));
        for (FunctionVolatility volatility : ImmutableList.of(
                FunctionVolatility.IMMUTABLE, FunctionVolatility.STABLE)) {
            Alias value = new Alias(javaUdf(key, volatility), "k");
            Plan outer = new LogicalProject<>(ImmutableList.of(value), left);
            Plan rewritten = rewriteWithOuter(outer, ImmutableList.of(value.toSlot()));
            Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        }
    }

    @Test
    public void testIndependentScalarSubqueriesHaveLinearScanCount() {
        LogicalOlapScan scan = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(),
                PlanConstructor.newOlapTable(0, "o", 1), ImmutableList.of("db"));
        Slot key = scan.getOutput().get(0);
        Plan outer = scan;
        int scalarCount = 6;
        for (int i = 1; i <= scalarCount; i++) {
            List<NamedExpression> outputs = new ArrayList<>(outer.getOutput());
            Alias count = new Alias(new Count(), "count_" + i);
            outer = rewriteScalarCount(outer, key, count, i);
            outputs.add(count.toSlot().withNullable(true));
            outer = new LogicalProject<>(outputs, outer);
        }
        // One original outer scan, one key-only copy and one inner scan per scalar.
        Assertions.assertEquals(2 * scalarCount + 1,
                outer.collectToList(LogicalOlapScan.class::isInstance).size());
        assertEveryProjectIsResolvable(outer);
        assertJoinConditionsResolvable(outer);
    }

    @Test
    public void testDependentScalarSubqueriesHaveLinearScanCount() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        StatementContext statementContext = MemoTestUtils.createStatementContext(context, "");
        context.setThreadLocalInfo();
        try {
            // All source scans, deep copies and CTE consumers must allocate IDs from
            // the same statement, just as they do during actual query planning.
            Plan outer = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(),
                    PlanConstructor.newOlapTable(0, "o", 1), ImmutableList.of("db"));
            Slot key = outer.getOutput().get(0);
            int depth = 20;
            for (int i = 1; i <= depth; i++) {
                Alias count = new Alias(new Count(), "dependent_count_" + i);
                outer = rewriteScalarCount(outer, key, count, i, statementContext);
                key = count.toSlot().withNullable(true);
            }
            // The first layer has three scans; every subsequent layer shares the prior
            // result in a CTE and adds only its own inner scan.
            Assertions.assertEquals(depth + 2, outer.collectToList(LogicalOlapScan.class::isInstance).size());
            List<LogicalCTEProducer<?>> producers = outer.collectToList(LogicalCTEProducer.class::isInstance);
            Assertions.assertEquals(depth - 1, producers.size());
            for (LogicalCTEProducer<?> producer : producers) {
                Assertions.assertTrue(statementContext.isForceMaterializeCTE(producer.getCteId()));
            }
            Assertions.assertEquals(depth - 1,
                    producers.stream().map(LogicalCTEProducer::getCteId).distinct().count());
            assertEveryProjectIsResolvable(outer);
            assertJoinConditionsResolvable(outer);
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testNestedCteAnchorIsHoistedBeforeCopyingKeys() {
        StatementContext statementContext = MemoTestUtils.createStatementContext(new ConnectContext(), "");
        LogicalOlapScan scan = PlanConstructor.newLogicalOlapScan(0, "o", 1);
        LogicalCTEProducer<Plan> producer = new LogicalCTEProducer<>(statementContext.getNextCTEId(), scan);
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(StatementScopeIdGenerator.newRelationId(),
                producer.getCteId(), "cte", producer);
        Plan anchor = new LogicalCTEAnchor<>(producer.getCteId(), producer, consumer);
        Plan outer = new LogicalProject<>(ImmutableList.copyOf(consumer.getOutput()), anchor);
        Plan rewritten = rewriteScalarCount(outer, consumer.getOutput().get(0),
                new Alias(new Count(), "c"), 1, statementContext);
        Assertions.assertInstanceOf(LogicalCTEAnchor.class, rewritten);
        Assertions.assertEquals(1, rewritten.collectToList(LogicalCTEProducer.class::isInstance).size());
        Assertions.assertEquals(2, rewritten.collectToList(LogicalCTEConsumer.class::isInstance).size());
        assertEveryProjectIsResolvable(rewritten);
        assertJoinConditionsResolvable(rewritten);
    }

    private static Plan rewriteScalarCount(Plan outer, Slot key, Alias count, int offset) {
        return rewriteScalarCount(outer, key, count, offset,
                MemoTestUtils.createStatementContext(new ConnectContext(), ""));
    }

    private static Plan rewriteScalarCount(Plan outer, Slot key, Alias count, int offset,
            StatementContext statementContext) {
        LogicalOlapScan inner = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(),
                PlanConstructor.newOlapTable(offset, "i" + offset, 1), ImmutableList.of("db"));
        Plan filter = new LogicalFilter<>(ImmutableSet.of(
                new LessThan(inner.getOutput().get(0), new Add(key, new BigIntLiteral(offset)))), inner);
        Plan aggregate = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), filter);
        LogicalApply<?, ?> apply = new LogicalApply<>(ImmutableList.of(key),
                LogicalApply.SubQueryType.SCALAR_SUBQUERY, false, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), true, false, outer, aggregate);
        return applyTheRule(apply, statementContext);
    }

    @Test
    public void testAnyValueOfTheSubqueryIsRejected() {
        // The subquery of the query
        //
        //     select o.k, (select any_value(i.v) from i where i.k < o.k) from o
        //
        // returns the value of an arbitrary row of the domain of an outer row. The rewrite
        // evaluates the subquery once for every correlation key, so the rows of the outer query
        // which own the same key share one any_value, while the original subquery evaluates the
        // any_value of every outer row on its own and may pick a different row for each of them
        // (see containsSensitiveSubqueryExpression and exposesSensitiveValue).
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "o", 1);
        Slot x = left.getOutput().get(0); // o.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "i", 1);
        Slot r1 = right.getOutput().get(0); // i.id
        Slot r2 = right.getOutput().get(1); // i.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new LessThan(r1, x)), right);
        Alias anyValue = new Alias(new AnyValue(r2), "av");
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> subquery =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(anyValue), where);
        LogicalApply<LogicalOlapScan, LogicalAggregate<LogicalFilter<LogicalOlapScan>>> apply =
                new LogicalApply<>(ImmutableList.of(x), LogicalApply.SubQueryType.SCALAR_SUBQUERY, false,
                        Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                        true, false, left, subquery);

        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> applyTheRule(apply));
        Assertions.assertTrue(exception.getMessage().contains("Unsupported correlated subquery"),
                "unexpected message: " + exception.getMessage());
    }

    @Test
    public void testObservableVolatileAggregateOutputIsRejected() {
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteScalarWithSensitiveOutput(slot -> new Sum(new Random()), false));
    }

    @Test
    public void testObservableVolatileAggregateOutputUnderScalarWrapperIsRejected() {
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteScalarWithSensitiveOutput(slot -> new Sum(new Random()), true));
    }

    @Test
    public void testAnyValueOfGroupedSubqueryUnderScalarWrapperIsRejected() {
        Assertions.assertThrows(AnalysisException.class,
                () -> rewriteScalarWithSensitiveOutput(AnyValue::new, true));
    }

    @Test
    public void testRepeatableGroupedValueUnderScalarWrapperIsAccepted() {
        Plan rewritten = rewriteScalarWithSensitiveOutput(slot -> new Count(slot), true);
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        assertEveryProjectIsResolvable(rewritten);
        assertJoinConditionsResolvable(rewritten);
    }

    private static Plan rewriteScalarWithSensitiveOutput(Function<Slot, AggregateFunction> function,
            boolean wrapped) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "o", 1);
        Slot key = left.getOutput().get(0);
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "i", 1);
        Slot innerKey = right.getOutput().get(0);
        Slot group = right.getOutput().get(1);
        Plan where = new LogicalFilter<>(ImmutableSet.of(new LessThan(innerKey, key)), right);
        Alias value = new Alias(function.apply(innerKey), "v");
        Plan subquery = new LogicalAggregate<>(wrapped ? ImmutableList.of(group) : ImmutableList.of(),
                ImmutableList.of(value), where);
        if (wrapped) {
            // SubqueryToApply exposes the second output; the first count checks cardinality.
            subquery = new LogicalAggregate<>(ImmutableList.of(),
                    ImmutableList.of(new Alias(new Count(), "cnt"),
                            new Alias(new AnyValue(value.toSlot()), "checked_value")), subquery);
        }
        LogicalApply<?, ?> apply = new LogicalApply<>(ImmutableList.of(key),
                LogicalApply.SubQueryType.SCALAR_SUBQUERY, false, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), true, false, left, subquery);
        return applyTheRule(apply);
    }

    @Test
    public void testAnyValueInAPulledHavingPredicateIsRejected() {
        // The HAVING predicate of the subquery
        //
        //     select o.id from o where exists (
        //         select count(*) from i where i.id < o.id group by i.name
        //         having any_value(count(*)) > o.id)
        //
        // was pulled into the apply (it references the outer row), and it reads an any_value of the
        // aggregation of the domain: the any_value of one correlation key is evaluated once by the
        // rewrite, while the original subquery evaluates it for every outer row which owns that key.
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "o", 1);
        Slot x = left.getOutput().get(0); // o.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "i", 1);
        Slot r1 = right.getOutput().get(0); // i.id
        Slot r2 = right.getOutput().get(1); // i.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new LessThan(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> subquery = new LogicalAggregate<>(
                ImmutableList.of(r2), ImmutableList.of(r2, count), where);
        Expression pulledHaving = new GreaterThan(new AnyValue(count.toSlot()), x);
        LogicalApply<LogicalOlapScan, LogicalAggregate<LogicalFilter<LogicalOlapScan>>> apply =
                new LogicalApply<>(ImmutableList.of(x), LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                        Optional.empty(), Optional.empty(), Optional.of(pulledHaving), Optional.empty(),
                        false, false, left, subquery);

        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> applyTheRule(apply));
        Assertions.assertTrue(exception.getMessage().contains("Unsupported correlated subquery"),
                "unexpected message: " + exception.getMessage());
    }

    @Test
    public void testVolatilePredicateOfTheOuterPlanIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalFilter<LogicalOlapScan> outer = new LogicalFilter<>(
                ImmutableSet.of(new GreaterThan(new Random(), new DoubleLiteral(0.5))), left);
        // the two evaluations of the outer plan would filter different rows, so the copied
        // correlation keys do not cover the outer rows
        Assertions.assertThrows(AnalysisException.class, () -> rewriteWithOuter(outer, ImmutableList.of(x)));
    }

    @Test
    public void testNoneMovableFunctionOfTheOuterPlanIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        Alias guard = new Alias(new AssertTrue(new GreaterThan(x, new BigIntLiteral(0)),
                new VarcharLiteral("the id has to be positive")), "guard");
        LogicalProject<LogicalOlapScan> outer = new LogicalProject<>(ImmutableList.of(x, guard), left);
        // assert_true is evaluated a second time in the copy of the outer plan, which could raise
        // its error for the rows the query of the user did not write it for
        Assertions.assertThrows(AnalysisException.class, () -> rewriteWithOuter(outer, ImmutableList.of(x)));
    }

    @Test
    public void testNestedApplyOfTheSubqueryIsRejected() {
        // the subquery of the subquery keeps its own correlation bookkeeping, which this rewrite
        // does not update: the right side of the apply of the outer subquery still contains the
        // nested apply, which the aggregation of one correlation key cannot evaluate
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        LogicalOlapScan nested = PlanConstructor.newLogicalOlapScan(2, "t3", 1);

        // the nested subquery: exists (select * from t3 where t3.id = t2.id), which the outer
        // subquery reads as a mark join
        LogicalApply<LogicalOlapScan, LogicalOlapScan> nestedApply = new LogicalApply<>(
                ImmutableList.of(r1), LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                right, nested);
        LogicalFilter<LogicalApply<LogicalOlapScan, LogicalOlapScan>> where =
                new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), nestedApply);
        Alias count = new Alias(new Count(), "c");
        LogicalAggregate<LogicalFilter<LogicalApply<LogicalOlapScan, LogicalOlapScan>>> agg =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), where);
        LogicalFilter<LogicalAggregate<LogicalFilter<LogicalApply<LogicalOlapScan, LogicalOlapScan>>>> having =
                new LogicalFilter<>(ImmutableSet.of(new EqualTo(count.toSlot(), new BigIntLiteral(0))), agg);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(
                ImmutableList.of(x), LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                left, having);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        Assertions.assertThrows(AnalysisException.class,
                () -> rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply)));
    }

    @Test
    public void testVolatileAggregateOutputWhichDoesNotFeedTheHavingIsAccepted() {
        Alias count = new Alias(new Count(), "c");
        Alias sum = new Alias(new Sum(new Random()), "s");
        Plan rewritten = rewriteWithGlobalAggregate(ImmutableList.of(count, sum),
                slot -> new EqualTo(count.toSlot(), new BigIntLiteral(0)), null, null);
        // the value of sum(random()) is not observed by the EXISTS (the HAVING clause only uses
        // count(*)), so the aggregation may compute the volatile argument once per correlation key
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        Assertions.assertTrue(containsCompensatedCount(rewritten));
        Assertions.assertTrue(containsGuardedAggregate(rewritten, Sum.class));
    }

    @Test
    public void testVolatileAggregateOutputWhichFeedsTheHavingIsRejected() {
        Alias count = new Alias(new Count(), "c");
        Alias sum = new Alias(new Sum(new Random()), "s");
        // the HAVING clause uses the aggregated value (sum(random()) is null holds for the row of
        // an empty input, so the aggregation has to be built on the outer side), which would be
        // computed once for two outer rows with the same correlation key
        Assertions.assertThrows(AnalysisException.class, () -> rewriteWithGlobalAggregate(
                ImmutableList.of(count, sum), slot -> new IsNull(sum.toSlot()), null, null));
    }

    @Test
    public void testVolatilePredicateOfTheSubqueryDomainIsRejected() {
        Alias count = new Alias(new Count(), "c");
        // which inner rows belong to the domain of a correlation key cannot be shared by two outer
        // rows with the same key
        Assertions.assertThrows(AnalysisException.class, () -> rewriteWithGlobalAggregate(
                ImmutableList.of(count), slot -> new EqualTo(count.toSlot(), new BigIntLiteral(0)), null,
                new LessThan(new Random(), new DoubleLiteral(0.5))));
    }

    @Test
    public void testInSubqueryExposesTheCorrelationKeyThroughTheWrappers() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        Alias count = new Alias(new Count(), "c");
        // select count(*) from t2 where t2.id = t1.id group by t2.id: the domain of one outer row
        // is one group of the aggregate, so the aggregation of the subquery stays on the inner side
        Plan subquery = new LogicalAggregate<>(ImmutableList.of(r1), ImmutableList.of(r1, count),
                new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right));
        // the projection of the select list of the IN subquery only exposes the value which the IN
        // compares, and it stays below the apply (see PullUpProjectUnderApply) so that this value
        // keeps its place in the output of the subquery
        subquery = new LogicalProject<>(ImmutableList.of(count.toSlot()), subquery);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(
                ImmutableList.of(x), LogicalApply.SubQueryType.IN_SUBQUERY, false,
                Optional.<Expression>of(x), Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                left, subquery);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        List<Plan> transformed = rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply));
        Assertions.assertEquals(1, transformed.size());
        Plan rewritten = transformed.get(0);
        Assertions.assertTrue(rewritten instanceof LogicalApply,
                "the projection of the select list keeps the original rewrite of an IN subquery");
        LogicalApply<?, ?> newApply = (LogicalApply<?, ?>) rewritten;
        Assertions.assertTrue(newApply.getCorrelationFilter().isPresent());
        // the join which unnests the apply reads the inner side of the correlation predicate from the
        // output of the subquery: every slot which the correlation filter needs has to be part of the
        // output of the rewritten subquery, otherwise CheckAfterRewrite rejects the plan
        for (Expression conjunct : ExpressionUtils.extractConjunction(newApply.getCorrelationFilter().get())) {
            for (Slot slot : conjunct.getInputSlots()) {
                if (!newApply.getCorrelationSlot().contains(slot)) {
                    Assertions.assertTrue(newApply.right().getOutput().contains(slot),
                            "the correlation key of the IN subquery has to be exposed: " + conjunct);
                }
            }
        }
        // the value which the IN compares is the first column of the subquery, so the key which the
        // rewrite appends to the output of the subquery may not take its place
        Assertions.assertEquals(count.toSlot(), newApply.right().getOutput().get(0).toSlot());
    }

    @Test
    public void testEqualityScalarAnyValueOfKeyIsAccepted() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "o", 1);
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "i", 1);
        Slot key = left.getOutput().get(0);
        Slot innerKey = right.getOutput().get(0);
        Plan where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(innerKey, key)), right);
        Plan aggregate = new LogicalAggregate<>(ImmutableList.of(),
                ImmutableList.of(new Alias(new AnyValue(innerKey), "v")), where);
        LogicalApply<?, ?> apply = new LogicalApply<>(ImmutableList.of(key),
                LogicalApply.SubQueryType.SCALAR_SUBQUERY, false, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), true, false, left, aggregate);
        LogicalApply<?, ?> rewritten = Assertions.assertInstanceOf(LogicalApply.class, applyTheRule(apply));
        Assertions.assertTrue(rewritten.getCorrelationFilter().isPresent());
        // A different payload is not fixed by the equality and cannot be shared.
        Plan sensitiveAggregate = new LogicalAggregate<>(ImmutableList.of(),
                ImmutableList.of(new Alias(new AnyValue(right.getOutput().get(1)), "v")), where);
        LogicalApply<?, ?> sensitive = (LogicalApply<?, ?>) apply.withChildren(left, sensitiveAggregate);
        Assertions.assertThrows(AnalysisException.class, () -> applyTheRule(sensitive));
    }

    @Test
    public void testGroupedEqualityInWithVolatileHavingIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "o", 1);
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "i", 1);
        Slot key = left.getOutput().get(0);
        Plan where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(right.getOutput().get(0), key)), right);
        Alias count = new Alias(new Count(), "c");
        Plan aggregate = new LogicalAggregate<>(ImmutableList.of(right.getOutput().get(1)),
                ImmutableList.of(count), where);
        Plan having = new LogicalFilter<>(ImmutableSet.of(
                new GreaterThan(new Add(count.toSlot(), new Random()), new DoubleLiteral(1.5))), aggregate);
        LogicalApply<?, ?> apply = new LogicalApply<>(ImmutableList.of(key),
                LogicalApply.SubQueryType.IN_SUBQUERY, false, Optional.of(key), Optional.empty(),
                Optional.empty(), Optional.empty(), false, false, left, having);
        Assertions.assertThrows(AnalysisException.class, () -> applyTheRule(apply));
    }

    @Test
    public void testInSubqueryWithAVolatileHavingIsRejected() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        Alias count = new Alias(new Count(), "c");
        Plan subquery = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count),
                new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right));
        // the subquery of select c from (select count(*) as c, random() as r ...) x where x.r < 0.5:
        // the predicate over the volatile column of the derived table decides whether the row
        // of an empty correlated domain is kept, which the groups of the inner side cannot
        // reproduce, and the aggregation of one outer row cannot be built on the outer side either
        // while the predicate is volatile
        Alias random = new Alias(new Random(), "r");
        subquery = new LogicalProject<>(ImmutableList.of(count.toSlot(), random), subquery);
        subquery = new LogicalFilter<>(ImmutableSet.of(new LessThan(random.toSlot(), new DoubleLiteral(0.5))),
                subquery);
        subquery = new LogicalProject<>(ImmutableList.of(count.toSlot()), subquery);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(
                ImmutableList.of(x), LogicalApply.SubQueryType.IN_SUBQUERY, false,
                Optional.<Expression>of(x), Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                left, subquery);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        Assertions.assertThrows(AnalysisException.class,
                () -> rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply)));
    }

    /**
     * build the plan of
     *
     *     outer exists (select count(*) from R where r1 = x having count(*) = 0)
     *
     * where the aggregation of the subquery has to be computed on the outer side (the HAVING clause
     * holds for an empty input), and apply the rule.
     */
    private Plan rewriteWithOuter(Plan outer, List<Slot> correlationSlots) {
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(r1, correlationSlots.get(0))), right);
        Alias count = new Alias(new Count(), "c");
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> agg =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), where);
        LogicalFilter<LogicalAggregate<LogicalFilter<LogicalOlapScan>>> having = new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(count.toSlot(), new BigIntLiteral(0))), agg);
        LogicalApply<Plan, LogicalFilter<LogicalAggregate<LogicalFilter<LogicalOlapScan>>>> apply =
                new LogicalApply<>(correlationSlots, LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                        Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                        outer, having);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        List<Plan> transformed = rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply));
        Assertions.assertEquals(1, transformed.size());
        return transformed.get(0);
    }

    /**
     * build the plan of
     *
     *     L exists (select outputs from R where r1 = x [and extraWherePredicate]
     *         [having havingOnAggregate])
     *
     * where a predicate of the HAVING clause which was pulled into the apply may be provided as
     * well, and apply the rule.
     */
    private Plan rewriteWithGlobalAggregate(List<NamedExpression> outputs,
            Function<Slot, Expression> havingOnAggregate, Function<Slot, Expression> pulledPredicate,
            Expression extraWherePredicate) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        ImmutableSet.Builder<Expression> whereConjuncts = ImmutableSet.builder();
        whereConjuncts.add(new EqualTo(r1, x));
        if (extraWherePredicate != null) {
            whereConjuncts.add(extraWherePredicate);
        }
        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(whereConjuncts.build(), right);
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> agg =
                new LogicalAggregate<>(ImmutableList.of(), outputs, where);
        Plan subquery = agg;
        if (havingOnAggregate != null) {
            subquery = new LogicalFilter<>(ImmutableSet.of(havingOnAggregate.apply(x)), subquery);
        }
        LogicalApply<LogicalOlapScan, Plan> apply =
                new LogicalApply<>(ImmutableList.of(x), LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                        Optional.empty(), Optional.empty(),
                        pulledPredicate == null ? Optional.empty() : Optional.of(pulledPredicate.apply(x)),
                        Optional.empty(), false, false, left, subquery);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        List<Plan> transformed = rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply));
        Assertions.assertEquals(1, transformed.size());
        return transformed.get(0);
    }

    private Plan rewriteWithGlobalAggregate(NamedExpression output,
            Function<Slot, Expression> havingOnAggregate, Function<Slot, Expression> pulledPredicate) {
        return rewriteWithGlobalAggregate(ImmutableList.of(output), havingOnAggregate, pulledPredicate, null);
    }

    /**
     * build the plan of
     *
     *     L exists (select count(*) from R where r1 = x [having count(*) > 0] having count(*) <= x)
     *
     * after the rule which pulls the correlated predicates out of the filter under the apply
     * (UnCorrelatedApplyFilter) moved the predicate of the HAVING clause into the apply, and
     * apply the rule which matches that apply. The projection of the select list of the subquery and
     * the predicates of the HAVING clause which do not reference the outer query may stay below the
     * apply.
     */
    private Plan rewriteWithCorrelatedHaving(boolean withProjection, boolean withRemainingHavingPredicate) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "count");
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> agg =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), where);
        Plan subquery = agg;
        if (withRemainingHavingPredicate) {
            subquery = new LogicalFilter<>(
                    ImmutableSet.of(new GreaterThan(count.toSlot(), new BigIntLiteral(0))), subquery);
        }
        if (withProjection) {
            subquery = new LogicalProject<>(ImmutableList.of(count.toSlot()), subquery);
        }
        Expression havingPredicate = new LessThanEqual(count.toSlot(), x);
        LogicalApply<LogicalOlapScan, Plan> apply =
                new LogicalApply<>(ImmutableList.of(x), LogicalApply.SubQueryType.EXITS_SUBQUERY, false,
                        Optional.empty(), Optional.empty(), Optional.of(havingPredicate), Optional.empty(),
                        false, false, left, subquery);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        List<Plan> transformed = rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply));
        Assertions.assertEquals(1, transformed.size());
        return transformed.get(0);
    }

    @Test
    public void testScalarSubqueryWithAGroupedAggregation() {
        // the domain of an outer row is exactly one group of the inner side, so the aggregation of
        // the subquery stays on the inner side; the count(*)/any_value(*) aggregation which
        // SubqueryToApply adds above it (the runtime check and the value of the scalar subquery) has
        // to group the rows of one correlation key as well, so that it does not mix the rows of two
        // outer rows with different keys
        Plan rewritten = rewriteTheScalarAggregationOfSubqueryToApply(false, null, new Count());
        Assertions.assertTrue(rewritten instanceof LogicalApply);
        LogicalApply<?, ?> apply = (LogicalApply<?, ?>) rewritten;
        Assertions.assertTrue(apply.getCorrelationFilter().isPresent());
        for (Expression conjunct : ExpressionUtils.extractConjunction(apply.getCorrelationFilter().get())) {
            for (Slot slot : conjunct.getInputSlots()) {
                if (!apply.getCorrelationSlot().contains(slot)) {
                    Assertions.assertTrue(apply.right().getOutput().contains(slot),
                            "the correlation key of the scalar subquery has to be exposed: " + conjunct);
                }
            }
        }
        LogicalAggregate<?> wrapper = aggregationOfTheRightSide(apply.right(), 0);
        Assertions.assertFalse(wrapper.getGroupByExpressions().isEmpty(),
                "the count(*)/any_value(*) aggregation has to keep the keys apart");
        Assertions.assertEquals(1, wrapper.getGroupByExpressions().size());
        LogicalAggregate<?> aggregation = aggregationOfTheRightSide(apply.right(), 1);
        Assertions.assertTrue(aggregation.getGroupByExpressions().stream()
                        .anyMatch(expression -> expression instanceof Slot),
                "the aggregation of the domain groups by the key as well");
    }

    @Test
    public void testScalarSubqueryWithAHavingClauseWhichHoldsForAnEmptyInput() {
        // the global aggregation of the subquery returns a row for an outer row with an empty
        // correlated domain (the count 0, which satisfies the HAVING clause), so the aggregation of
        // the domain is built on the outer side, and the count(*)/any_value(*) aggregation above it
        // is rebuilt for every correlation key
        Plan rewritten = rewriteTheScalarAggregationOfSubqueryToApply(true, new BigIntLiteral(0), new Count());
        Assertions.assertTrue(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty());
        Assertions.assertEquals(JoinType.LEFT_OUTER_JOIN,
                joinWhichPairsTheOuterRowsWithTheirKey(rewritten).getJoinType());
        Assertions.assertTrue(containsCompensatedCount(rewritten),
                "count(*) must not count the row which is kept for an empty correlated domain");
        LogicalAggregate<?> wrapper = aggregationOfTheRightSide(
                joinWhichPairsTheOuterRowsWithTheirKey(rewritten).right(), 0);
        Assertions.assertFalse(wrapper.getGroupByExpressions().isEmpty(),
                "the count(*)/any_value(*) aggregation has to keep the keys apart");
    }

    @Test
    public void testScalarSubqueryWhoseAggregationReturnsAValueOfItsOwnForAnEmptyInput() {
        // an array_agg of an empty correlated domain is an empty array, which SubqueryToApply
        // wraps around the output of the subquery with an nvl: the null which the original rewrite
        // keeps for the outer rows of an empty domain is turned into that value, so the subquery
        // keeps the aggregation of its domain on the inner side
        Plan rewritten = rewriteTheScalarAggregationOfSubqueryToApply(true, null, new ArrayAgg(new BigIntLiteral(1)));
        Assertions.assertTrue(rewritten instanceof LogicalApply);
    }

    /** the aggregate of the right side of an apply, walking down from its root */
    private static LogicalAggregate<?> aggregationOfTheRightSide(Plan right, int position) {
        Plan below = right;
        while (!(below instanceof LogicalAggregate)) {
            below = below.child(0);
        }
        LogicalAggregate<?> aggregate = (LogicalAggregate<?>) below;
        for (int i = 0; i < position; i++) {
            Plan child = aggregate.child(0);
            while (!(child instanceof LogicalAggregate)) {
                child = child.child(0);
            }
            aggregate = (LogicalAggregate<?>) child;
        }
        return aggregate;
    }

    /**
     * build the right side of a correlated scalar subquery the way SubqueryToApply builds it: the
     * count(*)/any_value(*) aggregation above the aggregation of the subquery (the count is the
     * runtime check of the scalar subquery, the any_value is its value), the projection of its select
     * list, and its aggregation (with the group by and the HAVING clause of the parameters), and apply
     * the rule.
     */
    private static Plan rewriteTheScalarAggregationOfSubqueryToApply(boolean globalAggregate,
            Expression havingValue, AggregateFunction aggregationFunction) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias value = new Alias(aggregationFunction, "c");
        List<Expression> groupBy = globalAggregate ? ImmutableList.of() : ImmutableList.of(r2);
        Plan aggregation = new LogicalAggregate<>(groupBy, ImmutableList.of(value), where);
        Plan subquery = new LogicalProject<>(ImmutableList.of(value.toSlot()), aggregation);
        if (havingValue != null) {
            subquery = new LogicalFilter<>(ImmutableSet.of(new EqualTo(value.toSlot(), havingValue)), subquery);
        }
        Alias count = new Alias(new Count(), "cnt");
        Alias anyValue = new Alias(new AnyValue(value.toSlot()), "v");
        Plan wrapped = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count, anyValue), subquery);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x),
                LogicalApply.SubQueryType.SCALAR_SUBQUERY, false, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), true, false, left, wrapped);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        List<Plan> transformed = rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply));
        Assertions.assertEquals(1, transformed.size());
        return transformed.get(0);
    }

    /**
     * build the plan of
     *
     *     L [subqueryType] (select count(*) [group by r2] from R where [predicate(r1, x)]
     *         [having count(*) = [havingValue]])
     *
     * and apply the rule which matches an apply on top of a filtered aggregate. A null havingValue
     * builds the subquery without a HAVING clause.
     */
    private static Plan rewrite(BiFunction<Slot, Slot, Expression> predicate, boolean globalAggregate,
            Expression havingValue, LogicalApply.SubQueryType subQueryType) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(
                ImmutableSet.of(predicate.apply(r1, x)), right);
        Alias count = new Alias(new Count(), "count");
        List<Expression> groupBy = globalAggregate ? ImmutableList.of() : ImmutableList.of(r2);
        List<NamedExpression> outputs = globalAggregate
                ? ImmutableList.of(count) : ImmutableList.of(r2, count);
        Plan subquery = new LogicalAggregate<>(groupBy, outputs, where);
        if (havingValue != null) {
            subquery = new LogicalFilter<>(ImmutableSet.of(new EqualTo(count.toSlot(), havingValue)), subquery);
        }
        // a scalar subquery of a query reads its value in the outer scope, the other subquery types do
        // not expose an output column
        boolean outputUsedInOuterScope = subQueryType == LogicalApply.SubQueryType.SCALAR_SUBQUERY;
        LogicalApply<LogicalOlapScan, Plan> apply =
                new LogicalApply<>(ImmutableList.of(x), subQueryType, false, Optional.empty(),
                        Optional.empty(), Optional.empty(), Optional.empty(), outputUsedInOuterScope, false,
                        left, subquery);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        List<Plan> transformed = rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply));
        Assertions.assertEquals(1, transformed.size());
        return transformed.get(0);
    }

    @Test
    public void testComputingProjectionBetweenTwoFiltersOfTheDomain() {
        // select t1.c1, (select t2.c2 + 0 from t2 where t2.c1 = t1.c1 and t2.c2 < 4) from t1:
        // the wrapper which SubqueryToApply adds to a scalar subquery whose output is read in the
        // outer scope takes the any_value of the value which the projection of the subquery computes,
        // and the predicate of the WHERE clause of the subquery sits in two filters: the correlated
        // one above the projection which computes the value, and another one below it. The rewrite
        // evaluates both of them, but it cannot merge the two filters, because the projection
        // between them computes a column of its own which the merged filter (which reads the child
        // of the deepest filter) cannot produce: the filters stay where they are and the rewrite
        // goes on (the walk accepts the shape instead of leaving the apply alone)
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        Alias computed = new Alias(new Add(r2, new BigIntLiteral(0)), "v");
        LogicalProject<LogicalFilter<LogicalOlapScan>> valueProjection = new LogicalProject<>(
                ImmutableList.of(computed), new LogicalFilter<>(
                        ImmutableSet.of(new LessThan(r2, new BigIntLiteral(4))), right));
        LogicalFilter<LogicalProject<LogicalFilter<LogicalOlapScan>>> correlatedFilter = new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(r1, x)), valueProjection);
        Alias wrapperCount = new Alias(new Count(), "cnt");
        Alias value = new Alias(new AnyValue(computed.toSlot()), "v");
        Plan wrapperOfTheScalarSubquery = new LogicalAggregate<>(ImmutableList.of(),
                ImmutableList.of(wrapperCount, value), correlatedFilter);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x),
                LogicalApply.SubQueryType.SCALAR_SUBQUERY, false, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), true, false, left, wrapperOfTheScalarSubquery);

        ConnectContext connectContext = new ConnectContext();
        Rule rule = new UnCorrelatedApplyAggregateFilter().buildRules().get(0);
        List<Plan> transformed = rule.transform(apply, MemoTestUtils.createCascadesContext(connectContext, apply));
        Assertions.assertEquals(1, transformed.size(),
                "the two filters of the domain have to be evaluated even though the projection "
                        + "between them computes the value of the subquery");
        Plan rewritten = transformed.get(0);
        List<LogicalApply<?, ?>> applies = rewritten.collectToList(LogicalApply.class::isInstance);
        Assertions.assertTrue(applies.isEmpty() || applies.get(0).getCorrelationFilter().isPresent(),
                "the predicate of the domain has to be pulled up into the apply");
        assertEveryProjectIsResolvable(rewritten);
        assertJoinConditionsResolvable(rewritten);
    }

    @Test
    public void testHavingWhichReadsTheOutputOfTheAggregateAboveTheAggregation() {
        // x in (select max(c) from (select count(*) c from R where r1 = x group by r2) y
        //     having max(c) <= x)
        // the HAVING clause was pulled into the apply and reads max(c), the output of the aggregate
        // above the aggregation of the count: the projections below that aggregate cannot produce
        // it, so they may only expose the correlation key
        Plan rewritten = rewriteTheNestedAggregationOfAnInSubquery();
        assertEveryProjectIsResolvable(rewritten);
        assertJoinConditionsResolvable(rewritten);
        List<Expression> correlationFilter = new ArrayList<>();
        List<LogicalApply<?, ?>> applies = rewritten.collectToList(LogicalApply.class::isInstance);
        for (LogicalApply<?, ?> apply : applies) {
            apply.getCorrelationFilter().map(ExpressionUtils::extractConjunction)
                    .ifPresent(correlationFilter::addAll);
        }
        for (LogicalFilter<?> filter : rewritten.<LogicalFilter>collectToList(LogicalFilter.class::isInstance)) {
            correlationFilter.addAll(filter.getConjuncts());
        }
        Assertions.assertTrue(correlationFilter.stream()
                        .flatMap(conjunct -> conjunct.getInputSlots().stream())
                        .anyMatch(slot -> "m".equals(slot.getName())),
                "the HAVING clause of the subquery must be evaluated above its aggregation");
    }

    @Test
    public void testControlArgumentOfTheAggregationIsNotGuarded() {
        // select (select topn_array(r1, 2) from R where r1 < x) from L
        // the number of values which topn_array keeps controls the aggregate: the guard of the row
        // which is kept for an empty correlated domain turns it into an if expression, which the
        // check of topn_array rejects, so the argument stays a literal while the values which the
        // aggregate aggregates are guarded
        Plan rewritten = rewriteAGlobalAggregation(LessThan::new,
                LogicalApply.SubQueryType.SCALAR_SUBQUERY, r1 -> new TopNArray(r1, new BigIntLiteral(2)));
        List<TopNArray> aggregates = new ArrayList<>();
        List<LogicalAggregate<?>> aggregations = rewritten.collectToList(LogicalAggregate.class::isInstance);
        for (LogicalAggregate<?> aggregate : aggregations) {
            for (NamedExpression output : aggregate.getOutputExpressions()) {
                aggregates.addAll(ExpressionUtils.<TopNArray>collectAll(ImmutableList.of(output),
                        TopNArray.class::isInstance));
            }
        }
        Assertions.assertEquals(1, aggregates.size(), "the aggregation of the subquery has to be kept");
        Assertions.assertTrue(aggregates.get(0).child(0) instanceof If,
                "the values which the aggregate aggregates have to be guarded");
        Assertions.assertEquals(new BigIntLiteral(2), aggregates.get(0).child(1),
                "the number of values to keep controls the aggregate and has to stay a literal");
    }

    @Test
    public void testTheAggregationAboveTheJoinWhichKeepsTheEmptyDomainReadsTheSlotsOfTheJoin() {
        // the left outer join which keeps the empty correlated domain fills the columns of its inner
        // side with nulls, so the join reports them as nullable (see JoinUtils.getJoinOutput) and the
        // aggregation above it has to read the slots which the join produces: the gender of the inner
        // table, a column which is declared not null, becomes the nullable gender of the join inside
        // sum(if(marker, gender, null)), because a reference to the not-nullable column makes
        // AdjustNullable convert it (and that conversion is reported as an error while fe_debug is
        // set)
        LogicalOlapScan innerScan = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(),
                PlanConstructor.student, ImmutableList.of("db"));
        Slot gender = innerScan.getOutput().get(1); // student.gender, a column which is not nullable
        Assertions.assertFalse(gender.nullable(), "the column of the inner side has to be not nullable");
        Plan rewritten = rewriteAGlobalAggregation(LessThan::new, LogicalApply.SubQueryType.SCALAR_SUBQUERY,
                ignored -> new Sum(gender), innerScan);

        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        LogicalJoin<?, ?> joinWhichKeepsTheEmptyDomain = joins.stream()
                .filter(join -> join.getJoinType() == JoinType.LEFT_OUTER_JOIN)
                .findFirst().get();
        List<Slot> joinOutput = joinWhichKeepsTheEmptyDomain.getOutput();
        List<Slot> columnsOfTheInnerSide = new ArrayList<>();
        List<LogicalAggregate> aggregates = rewritten.collectToList(LogicalAggregate.class::isInstance);
        for (LogicalAggregate<?> aggregate : aggregates) {
            for (NamedExpression output : aggregate.getOutputExpressions()) {
                for (Slot slot : output.getInputSlots()) {
                    if (joinOutput.stream().anyMatch(joinSlot -> joinSlot.getExprId().equals(slot.getExprId()))) {
                        columnsOfTheInnerSide.add(slot);
                    }
                }
            }
        }
        Assertions.assertFalse(columnsOfTheInnerSide.isEmpty(),
                "the aggregation has to read a column of the inner side");
        Assertions.assertTrue(joinOutput.containsAll(columnsOfTheInnerSide),
                "the aggregation above the join has to read the slots which the join produces: "
                        + columnsOfTheInnerSide);
    }

    @Test
    public void testTheValueOfAScalarSubqueryIsComputedBetweenTheAggregations() {
        // select o.k, (select count(*) + 1 from i where i.k = o.k group by i.g) from o: the value of
        // the scalar subquery is computed by the projection between the aggregation which counts the
        // rows of a correlation key (the wrapper which the scalar subquery rewrite adds) and the
        // aggregation of the domain, so the rewrite has to carry that projection and to read the
        // value it computes (the projection is not a projection which only passes the columns below it
        // through, see locateAggregate)
        assertScalarComputedProjectionRewritten(rewriteAScalarSubqueryWhichComputesItsValue(false));
    }

    @Test
    public void testScalarComputedProjectionAboveHavingIsRewritten() {
        assertScalarComputedProjectionRewritten(rewriteAScalarSubqueryWhichComputesItsValue(true));
    }

    private static void assertScalarComputedProjectionRewritten(Plan rewritten) {
        List<LogicalApply<?, ?>> applies = rewritten.collectToList(LogicalApply.class::isInstance);
        Assertions.assertEquals(1, applies.size(),
                "the scalar subquery has to stay an apply for the rule which unnests it");
        Assertions.assertTrue(applies.get(0).getCorrelationFilter().isPresent(),
                "the rule has to pull the predicate of the WHERE clause of the subquery into the apply");
        assertEveryProjectIsResolvable(rewritten);
        List<Alias> computedProjects = new ArrayList<>();
        for (LogicalProject<?> project : rewritten.<LogicalProject>collectToList(LogicalProject.class::isInstance)) {
            for (NamedExpression expression : project.getProjects()) {
                if (expression instanceof Alias && ((Alias) expression).child() instanceof Add) {
                    computedProjects.add((Alias) expression);
                }
            }
        }
        Assertions.assertFalse(computedProjects.isEmpty(),
                "the projection which computes the value of the subquery has to be kept");
        Slot value = computedProjects.get(0).toSlot();
        boolean theAggregationReadsTheValue = false;
        List<LogicalAggregate> aggregates = rewritten.collectToList(LogicalAggregate.class::isInstance);
        for (LogicalAggregate<?> aggregate : aggregates) {
            for (NamedExpression output : aggregate.getOutputExpressions()) {
                if (output.getInputSlots().contains(value)) {
                    theAggregationReadsTheValue = true;
                }
            }
        }
        Assertions.assertTrue(theAggregationReadsTheValue,
                "the aggregation above the projection has to read the value which it computes");
    }

    @Test
    public void testNestedNullableAggregationOfANotInSubqueryIsRewritten() {
        // select o.k from o where o.k not in (select max(c) from
        //     (select count(*) as c from i where i.k = o.k group by i.g) x)
        // The aggregation of an empty correlated domain of the subquery returns one row (the max of an
        // empty derived table is null), so the NOT IN of such an outer row is unknown and the row is
        // not returned. The rewrite keeps a row for such a key as well: the max above the aggregation
        // of the domain ignores that row (its marker is null) and returns the null of its empty input,
        // so the NOT IN of the outer row is unknown as well (see keepsTheRowOfAnEmptyDomain).
        Plan rewritten = rewriteANestedNullableAggregation(LogicalApply.SubQueryType.IN_SUBQUERY, true, false);
        assertEveryProjectIsResolvable(rewritten);
        Assertions.assertTrue(containsTheGuardOfTheKeptRow(rewritten),
                "the max above the aggregation of the domain has to ignore the row which is kept "
                        + "for an empty domain");
    }

    @Test
    public void testNestedNullableAggregationOfAnInSubqueryWhichIsUsedAsAValueIsRewritten() {
        // the value of an IN which is used as a value is its mark, so the null which the aggregation of
        // an empty derived table returns for an outer row and the false which the rewrite would return
        // for that row are observable as well
        Plan rewritten = rewriteANestedNullableAggregation(LogicalApply.SubQueryType.IN_SUBQUERY, false, true);
        assertEveryProjectIsResolvable(rewritten);
        Assertions.assertTrue(containsTheGuardOfTheKeptRow(rewritten),
                "the max above the aggregation of the domain has to ignore the row which is kept "
                        + "for an empty domain");
    }

    @Test
    public void testNestedNullableAggregationOfTheFilterOfAnInSubqueryIsRewritten() {
        // the same subquery as the filter of the outer rows: the null which the aggregation of an empty
        // derived table returns and the false which the rewrite returns for such a key reject the outer
        // row alike, so the rewrite is equivalent
        Plan rewritten = rewriteANestedNullableAggregation(LogicalApply.SubQueryType.IN_SUBQUERY, false, false);
        Assertions.assertFalse(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty(),
                "the IN subquery has to stay an apply for the rule which compares the outer value with "
                        + "the value of its aggregation");
    }

    @Test
    public void testCorrelatedFiltersOnBothSidesOfTheProjectionOfADerivedTableAreRewritten() {
        // select k from o where k in (
        //     select count(*) from (select i.k from i where i.k = o.k) x where x.k > o.k)
        // The predicate below the projection of the derived table and the predicate above it both
        // restrict the rows of the domain of an outer row: the walk of the rule reaches the filter
        // above the projection first, and it has to keep the walk going through the projection to the
        // filter below it (the rewrite replaces the filter of the WHERE clause of the subquery with the
        // aggregation which reads its child, so both predicates have to be pulled into the apply)
        Plan rewritten = rewriteTheTwoFiltersAroundTheProjectionOfADerivedTable();
        assertEveryProjectIsResolvable(rewritten);
        assertJoinConditionsResolvable(rewritten);
        List<Expression> conditions = new ArrayList<>();
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        for (LogicalJoin<?, ?> join : joins) {
            conditions.addAll(join.getHashJoinConjuncts());
            conditions.addAll(join.getOtherJoinConjuncts());
        }
        List<Expression> conjuncts = conditions.stream()
                .flatMap(condition -> ExpressionUtils.extractConjunction(condition).stream())
                .collect(ImmutableList.toImmutableList());
        Assertions.assertTrue(conjuncts.stream().anyMatch(conjunct -> conjunct instanceof GreaterThan),
                "the predicate of the filter above the projection has to be pulled into the join: " + conjuncts);
        Assertions.assertTrue(conjuncts.stream()
                        .anyMatch(conjunct -> conjunct instanceof EqualTo || conjunct instanceof NullSafeEqual),
                "the predicate of the filter below the projection has to be pulled into the join: " + conjuncts);
    }

    @Test
    public void testGlobalAggregationUnderAHavingOfTheDomainAggregationIsRewrittenForNotIn() {
        // select o.k from o where o.k not in (
        //     select max(c) from (select count(*) as c from i where i.k = o.k having count(*) > 0) x)
        // The HAVING clause removes the row of the count of an empty domain (the count 0 does not
        // satisfy it), so the max above it returns one row whose value is null: the NOT IN of such an
        // outer row is unknown and the row is not returned, while the rewrite would produce no row for
        // that key and its NOT IN would be true. The rewrite evaluates HAVING first, then restores
        // missing keys before the max, so the max returns null for its empty input.
        Plan rewritten = rewriteAGlobalAggregationUnderAHaving(LogicalApply.SubQueryType.IN_SUBQUERY, true, false);
        assertEveryProjectIsResolvable(rewritten);
        Assertions.assertTrue(containsTheGuardOfTheKeptRow(rewritten),
                "the max above the aggregation of the domain has to ignore the row which is kept "
                        + "for an empty domain");
        Assertions.assertTrue(hasLeftJoinAboveHaving(rewritten),
                "the keys removed by HAVING must be restored before the upper global aggregate");
    }

    @Test
    public void testGlobalAggregationUnderAHavingOfTheDomainAggregationIsRewrittenForAMarkIn() {
        // the value of such an IN is its mark, so the null which the aggregation of the empty input
        // returns for the outer row and the false which the rewrite would return for it are observable
        Plan rewritten = rewriteAGlobalAggregationUnderAHaving(LogicalApply.SubQueryType.IN_SUBQUERY, false, true);
        assertEveryProjectIsResolvable(rewritten);
        Assertions.assertTrue(containsTheGuardOfTheKeptRow(rewritten),
                "the max above the aggregation of the domain has to ignore the row which is kept "
                        + "for an empty domain");
        Assertions.assertTrue(hasLeftJoinAboveHaving(rewritten),
                "the keys removed by HAVING must be restored before the upper global aggregate");
    }

    @Test
    public void testGlobalAggregationUnderAHavingOfTheDomainAggregationIsRewrittenForAFilterIn() {
        // the same subquery as the filter of the outer rows: the null of the aggregation of the empty
        // input and the false which the rewrite returns for such a key reject the outer row alike
        Plan rewritten = rewriteAGlobalAggregationUnderAHaving(LogicalApply.SubQueryType.IN_SUBQUERY, false, false);
        Assertions.assertFalse(rewritten.collectToList(LogicalApply.class::isInstance).isEmpty(),
                "the IN subquery has to stay an apply for the rule which compares the outer value with "
                        + "the value of its aggregation");
    }

    @Test
    public void testAggregationWhichExposesAValueForAnEmptyInputIsRewritten() {
        // select o.k from o where o.k in (
        //     select coalesce(max(c), 0) from (select count(*) as c from i where i.k = o.k group by i.g) x)
        // The max of the empty derived table is null for an outer row whose domain has no group, and
        // the coalesce above it turns that null into the 0 which an outer row with the value 0 compares
        // with: the row matches the subquery, while the rewrite would have no row to compare it with and
        // the semi join would drop the outer row. The rewrite keeps a row for the key as well: the max
        // above the aggregation of the domain ignores it and returns the null of its empty input, and
        // the coalesce of the plan of the subquery turns that null into the 0 as well.
        Plan rewritten = rewriteAnAggregationWhichExposesAValueForAnEmptyInput();
        assertEveryProjectIsResolvable(rewritten);
        Assertions.assertTrue(containsTheGuardOfTheKeptRow(rewritten),
                "the max above the aggregation of the domain has to ignore the row which is kept "
                        + "for an empty domain");
    }

    @Test
    public void testExistsWhichObservesTheRowOfAnEmptyDomainIsRewritten() {
        // select t1.id from t1 where exists (select max(c) from
        //     (select count(*) as c from t2 where t2.id = t1.id group by t2.name) x
        //     having max(c) is null)
        // The HAVING clause keeps the row which the max returns for the empty derived table of a
        // correlation key whose domain is empty (the max of an empty input is null), so the EXISTS
        // reports those outer rows, while a rewrite which dropped the key would have no row for them
        // and the semi join would drop the outer rows. The rewrite keeps the row of such a key and lets
        // the max above the aggregation of the domain return the null of its empty input for it, so
        // that the HAVING clause decides on the row the way the original subquery does.
        Plan rewritten = rewriteAnExistsWhichObservesTheRowOfAnEmptyDomain();
        assertEveryProjectIsResolvable(rewritten);
        Assertions.assertTrue(containsTheGuardOfTheKeptRow(rewritten),
                "the max above the aggregation of the domain has to ignore the row which is kept "
                        + "for an empty domain");
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the EXISTS has to keep its semi join: " + joins);
    }

    @Test
    public void testExistsWhichGroupsTheRowOfAnEmptyDomainIsRewritten() {
        // select o.k from o where exists (
        //     select count(*) from (select count(*) as c from i where i.k = o.k) x group by c)
        // The count of the aggregation of the domain is global, so the original subquery computes one
        // row for every outer row, the outer rows whose correlated domain is empty included (the count
        // 0 of the empty derived table), and the count(*) above it groups that row: the group of the
        // count 0 has one row as well, so the EXISTS reports every outer row. The rewrite keeps the row
        // which the aggregation of the domain returns for an empty domain (the left outer join of the
        // aggregation of the outer side) and lets the aggregates above the aggregation of the domain
        // group it, so the row which they read for such a key is the row which the original subquery
        // computes for the key as well.
        Plan rewritten = rewriteAnExistsWhichGroupsTheRowOfAnEmptyDomain();
        assertEveryProjectIsResolvable(rewritten);
        List<LogicalJoin> joins = rewritten.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_OUTER_JOIN),
                "the aggregation of the domain has to keep the row of an empty correlated domain: " + joins);
        Assertions.assertTrue(joins.stream().anyMatch(join -> join.getJoinType() == JoinType.LEFT_SEMI_JOIN),
                "the EXISTS has to keep its semi join: " + joins);
        Assertions.assertFalse(containsTheGuardOfTheKeptRow(rewritten),
                "the aggregates above the aggregation of the domain group the row which it computes for "
                        + "an empty domain, so they must not ignore that row");
    }

    @Test
    public void testUpperGlobalAggregateConsumesRealRowOfLowerGlobalAggregate() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot key = left.getOutput().get(0);
        Slot group = right.getOutput().get(1);
        Plan where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(right.getOutput().get(0), key)), right);
        Alias count = new Alias(new Count(), "c");
        Plan grouped = new LogicalAggregate<>(ImmutableList.of(group), ImmutableList.of(count), where);
        Alias max = new Alias(new Max(count.toSlot()), "m");
        Plan lowerGlobal = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(max), grouped);
        Alias upperCount = new Alias(new Count(), "upper_count");
        Plan upperGlobal = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(upperCount), lowerGlobal);
        LogicalApply<?, ?> apply = new LogicalApply<>(ImmutableList.of(key),
                LogicalApply.SubQueryType.IN_SUBQUERY, false, Optional.of(key), Optional.empty(),
                Optional.empty(), Optional.empty(), false, false, left, upperGlobal);

        Plan rewritten = applyTheRule(apply);
        assertEveryProjectIsResolvable(rewritten);
        assertJoinConditionsResolvable(rewritten);
        LogicalApply<?, ?> rewrittenApply = rewritten.<LogicalApply>collectToList(LogicalApply.class::isInstance)
                .get(0);
        LogicalAggregate<?> upper = (LogicalAggregate<?>) rewrittenApply.right();
        // The lower global max produces a real NULL row, not a missing row: count(*) must count it.
        Assertions.assertEquals(upperCount, upper.getOutputExpressions().get(0));
        Assertions.assertTrue(upper.child().anyMatch(plan -> plan instanceof LogicalJoin
                && ((LogicalJoin<?, ?>) plan).getJoinType() == JoinType.LEFT_OUTER_JOIN));
    }

    /**
     * Whether the plan guards an aggregate above the aggregation of the domain with the marker of the
     * row which the rewrite keeps for an empty correlated domain (see guardAggregateArguments): the
     * guard is an If which reads the marker, and it makes the aggregate ignore that row, so that the
     * aggregate returns the value of an empty input for the key.
     */
    private static boolean containsTheGuardOfTheKeptRow(Plan plan) {
        for (LogicalAggregate<?> aggregate : plan.<LogicalAggregate>collectToList(LogicalAggregate.class::isInstance)) {
            for (NamedExpression output : aggregate.getOutputExpressions()) {
                for (If guard : output.<If>collectToList(If.class::isInstance)) {
                    if (guard.getCondition() instanceof Slot
                            && CORRELATION_MATCH_MARKER.equals(((Slot) guard.getCondition()).getName())) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static boolean hasLeftJoinAboveHaving(Plan plan) {
        return plan.<LogicalJoin>collectToList(LogicalJoin.class::isInstance).stream()
                .anyMatch(join -> join.getJoinType() == JoinType.LEFT_OUTER_JOIN
                        && join.right().anyMatch(LogicalFilter.class::isInstance)
                        && join.right().anyMatch(LogicalAggregate.class::isInstance));
    }

    /** whether every projection of the plan only reads columns which its child produces */
    private static void assertEveryProjectIsResolvable(Plan plan) {
        for (LogicalProject<?> project : plan.<LogicalProject>collectToList(LogicalProject.class::isInstance)) {
            List<Slot> available = project.child().getOutput();
            for (NamedExpression expression : project.getProjects()) {
                Assertions.assertTrue(available.containsAll(expression.getInputSlots()),
                        "the projection " + expression + " has to be resolvable by its child");
            }
        }
    }

    /**
     * build the plan of
     *
     *     L in (select max(c) from (select count(*) c from R where r1 = x group by r2) y
     *         having max(c) <= x)
     *
     * and apply the rule: the correlation filter of the apply is the HAVING clause which was pulled
     * up, and it reads the output of the aggregate above the aggregation of the count.
     */
    private static Plan rewriteTheNestedAggregationOfAnInSubquery() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        List<Expression> groupBy = ImmutableList.of(r2);
        List<NamedExpression> outputs = ImmutableList.of(r2, count);
        Plan aggregationOfTheCount = new LogicalAggregate<>(groupBy, outputs, where);
        Plan projectionOfTheCount = new LogicalProject<>(ImmutableList.of(count.toSlot()), aggregationOfTheCount);
        Alias max = new Alias(new Max(count.toSlot()), "m");
        Plan aggregationOfTheMax =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(max), projectionOfTheCount);
        Plan projectionOfTheSelectList = new LogicalProject<>(ImmutableList.of(max.toSlot()), aggregationOfTheMax);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x),
                LogicalApply.SubQueryType.IN_SUBQUERY, false, Optional.of(x), Optional.empty(),
                Optional.of(new LessThanEqual(max.toSlot(), x)), Optional.empty(), false, false,
                left, projectionOfTheSelectList);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     L (select [aggregationFunction] from R where [predicate(r1, x)])
     *
     * and apply the rule which matches an apply on top of a filtered global aggregation.
     */
    private static Plan rewriteAGlobalAggregation(BiFunction<Slot, Slot, Expression> predicate,
            LogicalApply.SubQueryType subQueryType, Function<Slot, AggregateFunction> aggregationFunction) {
        return rewriteAGlobalAggregation(predicate, subQueryType, aggregationFunction,
                PlanConstructor.newLogicalOlapScan(1, "t2", 1));
    }

    /**
     * build the plan of
     *
     *     L (select [aggregationFunction] from R where [predicate(r1, x)])
     *
     * over the given inner scan and apply the rule which matches an apply on top of a filtered
     * global aggregation.
     */
    private static Plan rewriteAGlobalAggregation(BiFunction<Slot, Slot, Expression> predicate,
            LogicalApply.SubQueryType subQueryType, Function<Slot, AggregateFunction> aggregationFunction,
            LogicalOlapScan innerScan) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        Slot r1 = innerScan.getOutput().get(0); // the first column of the inner scan

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(
                ImmutableSet.of(predicate.apply(r1, x)), innerScan);
        Alias value = new Alias(aggregationFunction.apply(r1), "c");
        Plan subquery = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(value), where);
        boolean outputUsedInOuterScope = subQueryType == LogicalApply.SubQueryType.SCALAR_SUBQUERY;
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x), subQueryType,
                false, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                outputUsedInOuterScope, false, left, subquery);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     o in (select count(*) from (select i.k from i where i.k = o.k) x where x.k > o.k)
     *
     * whose correlated predicate sits in the filter below the projection of the derived table and whose
     * second predicate sits in the filter above it, and apply the rule.
     */
    private static Plan rewriteTheTwoFiltersAroundTheProjectionOfADerivedTable() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        LogicalFilter<LogicalOlapScan> filterBelowTheProjection =
                new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Plan projection = new LogicalProject<>(ImmutableList.of(r1), filterBelowTheProjection);
        LogicalFilter<Plan> filterAboveTheProjection = new LogicalFilter<>(
                ImmutableSet.of(new GreaterThan(r1, x)), projection);
        Alias count = new Alias(new Count(), "c");
        Plan aggregation = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count),
                filterAboveTheProjection);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x),
                LogicalApply.SubQueryType.IN_SUBQUERY, false, Optional.of(x), Optional.empty(),
                Optional.empty(), Optional.empty(), false, false, left, aggregation);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     o [subqueryType] (select max(c) from (select count(*) as c from i where i.k = o.k
     *         having count(*) > 0) x)
     *
     * whose aggregation of the domain is a global one whose row a HAVING clause may remove, and apply
     * the rule. The subquery is negated when isNot is set, and it is compared with the value of the
     * outer row (its plan is a mark join) when comparesTheValue is set.
     */
    private static Plan rewriteAGlobalAggregationUnderAHaving(LogicalApply.SubQueryType subQueryType,
            boolean isNot, boolean comparesTheValue) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        Plan aggregationOfTheCount =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), where);
        LogicalFilter<Plan> having = new LogicalFilter<>(
                ImmutableSet.of(new GreaterThan(count.toSlot(), new BigIntLiteral(0))), aggregationOfTheCount);
        Alias max = new Alias(new Max(count.toSlot()), "m");
        Plan aggregationOfTheMax = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(max), having);
        Plan projection = new LogicalProject<>(ImmutableList.of(max.toSlot()), aggregationOfTheMax);
        Optional<Expression> compareExpr = subQueryType == LogicalApply.SubQueryType.IN_SUBQUERY
                ? Optional.of(x) : Optional.empty();
        Optional<MarkJoinSlotReference> markJoinSlotReference = comparesTheValue
                ? Optional.of(new MarkJoinSlotReference("mark"))
                : Optional.empty();
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x), subQueryType,
                isNot, compareExpr, Optional.empty(), Optional.empty(), markJoinSlotReference,
                false, false, left, projection);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     o in (select coalesce(max(c), 0) from
     *         (select count(*) as c from i where i.k = o.k group by i.g) x)
     *
     * whose projection above the global aggregation of the value exposes a value of its own for the
     * empty input of a correlation key, and apply the rule.
     */
    private static Plan rewriteAnAggregationWhichExposesAValueForAnEmptyInput() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        Plan aggregationOfTheCount =
                new LogicalAggregate<>(ImmutableList.of(r2), ImmutableList.of(r2, count), where);
        Alias max = new Alias(new Max(count.toSlot()), "m");
        Plan aggregationOfTheMax = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(max),
                aggregationOfTheCount);
        Alias exposed = new Alias(new Coalesce(max.toSlot(), new BigIntLiteral(0)), "v");
        Plan projection = new LogicalProject<>(ImmutableList.of(exposed), aggregationOfTheMax);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x),
                LogicalApply.SubQueryType.IN_SUBQUERY, false, Optional.of(x), Optional.empty(),
                Optional.empty(), Optional.empty(), false, false, left, projection);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     exists (select max(c) from (select count(*) as c from R where r1 = x group by r2) y
     *         having max(c) is null)
     *
     * and apply the rule: the HAVING clause is the filter which sits between the apply and the
     * aggregation of the max, and it reads the output of that aggregation. The HAVING clause holds for
     * the row which the max returns for the empty input of a correlation key (the max of the empty
     * derived table is null), so that row exists for the subquery and the rewrite keeps it.
     */
    private static Plan rewriteAnExistsWhichObservesTheRowOfAnEmptyDomain() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        Plan aggregationOfTheCount =
                new LogicalAggregate<>(ImmutableList.of(r2), ImmutableList.of(r2, count), where);
        Alias max = new Alias(new Max(count.toSlot()), "m");
        Plan aggregationOfTheMax = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(max),
                aggregationOfTheCount);
        LogicalFilter<Plan> having = new LogicalFilter<>(ImmutableSet.of(new IsNull(max.toSlot())),
                aggregationOfTheMax);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x),
                LogicalApply.SubQueryType.EXITS_SUBQUERY, false, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), false, false, left, having);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     o exists (select count(*) from (select count(*) as c from i where i.k = o.k) x group by c)
     *
     * whose aggregation of the domain is global (the count of the derived table of the correlated
     * domain returns the count 0 for an empty domain) and whose aggregation above it groups the rows
     * of that count, and apply the rule.
     */
    private static Plan rewriteAnExistsWhichGroupsTheRowOfAnEmptyDomain() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        Plan aggregationOfTheCount = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(count), where);
        Alias countOfTheDerivedTable = new Alias(new Count(), "n");
        Plan aggregationAboveTheCount = new LogicalAggregate<>(ImmutableList.of(count.toSlot()),
                ImmutableList.of(countOfTheDerivedTable, count.toSlot()), aggregationOfTheCount);
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x),
                LogicalApply.SubQueryType.EXITS_SUBQUERY, false, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), false, false, left, aggregationAboveTheCount);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     o (select count(*) + 1 from i where i.k = o.k group by i.g)
     *
     * the way SubqueryToApply builds a scalar subquery: the aggregation which counts the rows of a
     * correlation key and reads the value of the subquery (count(*)/any_value(*)), the projection
     * which computes that value (count(*) + 1), the aggregation of the rows below it and the filter
     * of the WHERE clause, and apply the rule.
     */
    private static Plan rewriteAScalarSubqueryWhichComputesItsValue(boolean withHaving) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        Plan aggregation = new LogicalAggregate<>(ImmutableList.of(r2), ImmutableList.of(r2, count), where);
        if (withHaving) {
            aggregation = new LogicalFilter<>(
                    ImmutableSet.of(new GreaterThan(count.toSlot(), new BigIntLiteral(0))), aggregation);
        }
        Alias computed = new Alias(new Add(count.toSlot(), new BigIntLiteral(1)), "v");
        Plan projection = new LogicalProject<>(ImmutableList.of(computed), aggregation);
        Alias wrapperCount = new Alias(new Count(), "cnt");
        Alias value = new Alias(new AnyValue(computed.toSlot()), "v");
        Plan wrapperOfTheScalarSubquery =
                new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(wrapperCount, value), projection);
        LogicalApply<LogicalOlapScan, Plan> apply =
                new LogicalApply<>(ImmutableList.of(x), LogicalApply.SubQueryType.SCALAR_SUBQUERY, false,
                        Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), true, false,
                        left, wrapperOfTheScalarSubquery);
        return applyTheRule(apply);
    }

    /**
     * build the plan of
     *
     *     o [subqueryType] (select max(c) from (select count(*) as c from i where i.k = o.k group by i.g) x)
     *
     * whose aggregation above the aggregation of the domain is a global one which returns null for an
     * empty input, and apply the rule. The subquery is negated when isNot is set, and it is compared
     * with the value of the outer row (its plan is a mark join) when comparesTheValue is set.
     */
    private static Plan rewriteANestedNullableAggregation(LogicalApply.SubQueryType subQueryType,
            boolean isNot, boolean comparesTheValue) {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(0, "t1", 1);
        Slot x = left.getOutput().get(0); // t1.id
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(1, "t2", 1);
        Slot r1 = right.getOutput().get(0); // t2.id
        Slot r2 = right.getOutput().get(1); // t2.name

        LogicalFilter<LogicalOlapScan> where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(r1, x)), right);
        Alias count = new Alias(new Count(), "c");
        Plan aggregation = new LogicalAggregate<>(ImmutableList.of(r2), ImmutableList.of(r2, count), where);
        Plan projection = new LogicalProject<>(ImmutableList.of(count.toSlot()), aggregation);
        Alias max = new Alias(new Max(count.toSlot()), "m");
        Plan globalAggregate = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(max), projection);
        Optional<Expression> compareExpr = subQueryType == LogicalApply.SubQueryType.IN_SUBQUERY
                ? Optional.of(x) : Optional.empty();
        Optional<MarkJoinSlotReference> markJoinSlotReference = comparesTheValue
                ? Optional.of(new MarkJoinSlotReference("mark"))
                : Optional.empty();
        LogicalApply<LogicalOlapScan, Plan> apply = new LogicalApply<>(ImmutableList.of(x), subQueryType,
                isNot, compareExpr, Optional.empty(), Optional.empty(), markJoinSlotReference,
                false, false, left, globalAggregate);
        return applyTheRule(apply);
    }
}
