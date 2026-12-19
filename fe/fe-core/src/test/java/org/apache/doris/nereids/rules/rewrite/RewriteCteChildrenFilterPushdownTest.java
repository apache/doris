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

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Tests producer-side CTE filter construction in {@link RewriteCteChildren}.
 */
class RewriteCteChildrenFilterPushdownTest {

    private static class Fixture {
        private final LogicalOlapScan scan;
        private final Slot idSlot;
        private final Slot nameSlot;

        private Fixture() {
            scan = PlanConstructor.newLogicalOlapScan(0, "t1", 0);
            idSlot = scan.getOutput().get(0);
            nameSlot = scan.getOutput().get(1);
        }

        private Plan rewriteWithConsumerFilters(List<Set<Expression>> filtersAboveEachConsumer) {
            CTEId cteId = new CTEId(1);
            LogicalCTEProducer<LogicalOlapScan> producer = new LogicalCTEProducer<>(cteId, scan);
            CascadesContext cascadesContext = MemoTestUtils.createCascadesContext(new ConnectContext(), producer);
            List<LogicalCTEConsumer> consumers = new ArrayList<>();
            for (int i = 0; i < filtersAboveEachConsumer.size(); i++) {
                LogicalCTEConsumer consumer = new LogicalCTEConsumer(
                        PlanConstructor.getNextRelationId(), cteId, "cte1", producer);
                consumers.add(consumer);
                Set<Expression> filters = filtersAboveEachConsumer.get(i);
                if (filters != null) {
                    for (Expression filter : filters) {
                        cascadesContext.putConsumerIdToFilter(consumer.getRelationId(), filter);
                    }
                }
            }
            cascadesContext.getCteIdToConsumers().put(cteId, ImmutableSet.copyOf(consumers));
            Plan rewritten = new RewriteCteChildren(ImmutableList.of(), false)
                    .visitLogicalCTEProducer(producer, cascadesContext);
            return ((LogicalCTEProducer<?>) rewritten).child();
        }
    }

    private static Set<Set<Expression>> normalizeDisjuncts(Expression expression) {
        Set<Set<Expression>> result = new HashSet<>();
        if (expression instanceof Or) {
            for (Expression disjunct : ((Or) expression).children()) {
                result.add(new HashSet<>(ExpressionUtils.extractConjunction(disjunct)));
            }
        } else {
            result.add(new HashSet<>(ExpressionUtils.extractConjunction(expression)));
        }
        return result;
    }

    private static Expression findOr(Set<Expression> conjuncts) {
        return conjuncts.stream().filter(e -> e instanceof Or).findFirst()
                .orElseThrow(() -> new AssertionError("Expected an OR conjunct in " + conjuncts));
    }

    @Test
    void testSharedRangeIsPreservedForBothConsumers() {
        Fixture fixture = new Fixture();
        Expression gt1 = new GreaterThan(fixture.idSlot, new IntegerLiteral(1));
        Expression lt5 = new LessThan(fixture.idSlot, new IntegerLiteral(5));
        Plan child = fixture.rewriteWithConsumerFilters(ImmutableList.of(
                ImmutableSet.of(gt1, lt5),
                ImmutableSet.of(gt1, lt5)));

        LogicalFilter<?> filter = (LogicalFilter<?>) Assertions.assertInstanceOf(LogicalFilter.class, child);
        Assertions.assertEquals(ImmutableSet.of(gt1, lt5), filter.getConjuncts());
    }

    @Test
    void testExtraConjunctOnOneConsumerDoesNotLoseSharedRange() {
        Fixture fixture = new Fixture();
        Expression gt1 = new GreaterThan(fixture.idSlot, new IntegerLiteral(1));
        Expression lt5 = new LessThan(fixture.idSlot, new IntegerLiteral(5));
        Expression nameIsNull = new IsNull(fixture.nameSlot);
        Plan child = fixture.rewriteWithConsumerFilters(ImmutableList.of(
                ImmutableSet.of(gt1, lt5, nameIsNull),
                ImmutableSet.of(gt1, lt5)));

        LogicalFilter<?> filter = (LogicalFilter<?>) Assertions.assertInstanceOf(LogicalFilter.class, child);
        Assertions.assertEquals(ImmutableSet.of(gt1, lt5), filter.getConjuncts());
    }

    @Test
    void testDifferentRangesAreOred() {
        Fixture fixture = new Fixture();
        Expression gt1 = new GreaterThan(fixture.idSlot, new IntegerLiteral(1));
        Expression lt5 = new LessThan(fixture.idSlot, new IntegerLiteral(5));
        Expression gt10 = new GreaterThan(fixture.idSlot, new IntegerLiteral(10));
        Expression lt20 = new LessThan(fixture.idSlot, new IntegerLiteral(20));
        Plan child = fixture.rewriteWithConsumerFilters(ImmutableList.of(
                ImmutableSet.of(gt1, lt5),
                ImmutableSet.of(gt10, lt20)));

        LogicalFilter<?> filter = (LogicalFilter<?>) Assertions.assertInstanceOf(LogicalFilter.class, child);
        Assertions.assertEquals(1, filter.getConjuncts().size());
        Assertions.assertEquals(ImmutableSet.of(
                ImmutableSet.of(gt1, lt5),
                ImmutableSet.of(gt10, lt20)),
                normalizeDisjuncts(findOr(filter.getConjuncts())));
    }

    @Test
    void testSharedRangeAndDifferentExtraConjunctsAreCombined() {
        Fixture fixture = new Fixture();
        Expression gt1 = new GreaterThan(fixture.idSlot, new IntegerLiteral(1));
        Expression lt5 = new LessThan(fixture.idSlot, new IntegerLiteral(5));
        Expression nameA = new EqualTo(fixture.nameSlot, new StringLiteral("a"));
        Expression nameB = new EqualTo(fixture.nameSlot, new StringLiteral("b"));
        Plan child = fixture.rewriteWithConsumerFilters(ImmutableList.of(
                ImmutableSet.of(gt1, lt5, nameA),
                ImmutableSet.of(gt1, lt5, nameB)));

        LogicalFilter<?> filter = (LogicalFilter<?>) Assertions.assertInstanceOf(LogicalFilter.class, child);
        Assertions.assertEquals(3, filter.getConjuncts().size());
        Assertions.assertTrue(filter.getConjuncts().containsAll(ImmutableSet.of(gt1, lt5)));
        Assertions.assertEquals(ImmutableSet.of(
                ImmutableSet.of(nameA),
                ImmutableSet.of(nameB)),
                normalizeDisjuncts(findOr(filter.getConjuncts())));
    }

    @Test
    void testSkipProducerFilterWhenAnyConsumerHasNoFilter() {
        Fixture fixture = new Fixture();
        Expression gt1 = new GreaterThan(fixture.idSlot, new IntegerLiteral(1));
        Expression lt5 = new LessThan(fixture.idSlot, new IntegerLiteral(5));
        Plan child = fixture.rewriteWithConsumerFilters(Arrays.asList(
                ImmutableSet.of(gt1, lt5),
                null));

        Assertions.assertSame(fixture.scan, child);
    }
}
