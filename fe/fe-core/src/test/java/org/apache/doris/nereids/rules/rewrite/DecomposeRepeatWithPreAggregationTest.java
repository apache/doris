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

import org.apache.doris.nereids.rules.rewrite.DistinctAggStrategySelector.DistinctSelectorContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.FinalizeCombinator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Grouping;
import org.apache.doris.nereids.trees.expressions.functions.scalar.GroupingId;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Repeat.RepeatType;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * UT for {@link DecomposeRepeatWithPreAggregation}.
 */
public class DecomposeRepeatWithPreAggregationTest extends TestWithFeService implements MemoPatternMatchSupported {
    private DecomposeRepeatWithPreAggregation rule;
    private DistinctSelectorContext ctx;

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("decompose_repeat_with_preagg");
        createTable(
                "create table decompose_repeat_with_preagg.t1 (\n"
                        + "a int, b int, c int, d int\n"
                        + ")\n"
                        + "distributed by hash(a) buckets 1\n"
                        + "properties('replication_num' = '1');"
        );
        connectContext.setDatabase("decompose_repeat_with_preagg");
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        rule = DecomposeRepeatWithPreAggregation.INSTANCE;
        ctx = new DistinctSelectorContext(
                MemoTestUtils.createCascadesContext(
                        new LogicalEmptyRelation(org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                                ImmutableList.of())).getStatementContext(),
                MemoTestUtils.createCascadesContext(
                        new LogicalEmptyRelation(org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                                ImmutableList.of())));
    }

    @Test
    void rewriteWithAggStateSplitsMaximumGroupingSet() {
        for (String grouping : ImmutableList.of("rollup(a,b,c)", "cube(a,b,c)",
                "grouping sets ((a), (a,b,c), (a,b), (), ())",
                "grouping sets ((a,b,c), (a,b,c), (a,b), (), ())")) {
            Plan plan = PlanChecker.from(connectContext)
                    .analyze("select a,b,c,avg(d),sum(d),count(*),count(d),min(d),max(d),"
                            + "sum0(d),any_value(d),bool_and(d>0),bool_or(d>0),group_bit_and(a),"
                            + "group_bit_or(a),group_bit_xor(a),grouping(a),grouping_id(a,b,c) from t1 group by "
                            + grouping)
                    .rewrite().getPlan();
            String shape = plan.treeString();
            Assertions.assertTrue(shape.contains("avg_combine"), shape);
            Assertions.assertTrue(shape.contains("avg_merge"), shape);
            for (String function : ImmutableList.of("sum", "sum0", "count", "min", "max", "any_value",
                    "bool_and", "bool_or", "group_bit_and", "group_bit_or", "group_bit_xor")) {
                Assertions.assertFalse(shape.contains(function + "_combine"), shape);
                Assertions.assertFalse(shape.contains(function + "_merge"), shape);
                Assertions.assertFalse(shape.contains(function + "_finalize"), shape);
            }
            Assertions.assertTrue(shape.contains("avg_finalize"), shape);
            Assertions.assertTrue(plan.anyMatch(node -> node instanceof LogicalCTEAnchor), shape);
            LogicalUnion union = (LogicalUnion) plan.collectFirst(node -> node instanceof LogicalUnion).get();
            Assertions.assertInstanceOf(LogicalProject.class, union.child(1));
            Assertions.assertInstanceOf(LogicalCTEConsumer.class, union.child(1).child(0));
            Assertions.assertTrue(((LogicalProject<?>) union.child(1)).getProjects().stream()
                    .anyMatch(expr -> expr.containsType(FinalizeCombinator.class)), shape);
            Assertions.assertFalse(union.child(1).anyMatch(node -> node instanceof LogicalAggregate), shape);
            for (int i = 0; i < union.getOutput().size(); i++) {
                Assertions.assertFalse(union.getOutput().get(i).getDataType().isAggStateType(), shape);
                Assertions.assertEquals(union.getRegularChildrenOutputs().get(0).get(i).getDataType(),
                        union.getRegularChildrenOutputs().get(1).get(i).getDataType(), shape);
            }
            int expectedSets = grouping.startsWith("cube") ? 8 : grouping.startsWith("rollup") ? 4 : 5;
            Assertions.assertTrue(plan.anyMatch(node -> node instanceof LogicalRepeat
                    && ((LogicalRepeat<?>) node).getGroupingSets().size() == expectedSets - 1
                    && node.child(0) instanceof LogicalCTEConsumer), shape);
        }
        PlanChecker.from(connectContext).checkExplain(
                "select a,b,c,avg(d),count(*) from t1 group by rollup(a,b,c)", planner -> {
                    String shape = planner.getOptimizedPlan().treeString();
                    Assertions.assertTrue(shape.contains("avg_combine"), shape);
                    Assertions.assertTrue(shape.contains("avg_merge"), shape);
                    Assertions.assertTrue(shape.contains("avg_finalize"), shape);
                });
    }

    @Test
    void aggStateHandlesGroupingArgumentsAndExpressions() {
        for (String sql : ImmutableList.of(
                "select a,b,c,avg(a),avg(a)+sum(d) from t1 group by rollup(a,b,c)",
                "select a+1,b,c,avg(d+1) from t1 group by rollup(a+1,b,c)",
                "select avg(d) from t1 group by rollup(a,b,c) having avg(d)>1",
                "select c,a,b,grouping(c),avg(d),grouping_id(c,a,b),count(*) "
                        + "from t1 group by grouping sets ((a),(a,b,c),(a,b),())",
                "select a,b,c,avg(cast(d as decimal(18,2))) from t1 group by rollup(a,b,c)",
                "with t as (select * from t1) select a,b,c,avg(d) from t group by rollup(a,b,c)")) {
            PlanChecker checker = PlanChecker.from(connectContext).analyze(sql);
            List<Slot> originalOutput = checker.getPlan().getOutput();
            Plan rewritten = checker.rewrite().getPlan();
            String shape = rewritten.treeString();
            Assertions.assertTrue(shape.contains("avg_combine"), shape);
            Assertions.assertTrue(shape.contains("avg_merge"), shape);
            Assertions.assertTrue(shape.contains("avg_finalize"), shape);
            Assertions.assertEquals(originalOutput.size(), rewritten.getOutput().size(), shape);
            for (int i = 0; i < originalOutput.size(); i++) {
                Assertions.assertEquals(originalOutput.get(i).getExprId(),
                        rewritten.getOutput().get(i).getExprId(), shape);
                Assertions.assertEquals(originalOutput.get(i).getDataType(),
                        rewritten.getOutput().get(i).getDataType(), shape);
            }
            PlanChecker.from(connectContext).checkExplain(sql, planner -> {
                Assertions.assertTrue(planner.getOptimizedPlan().treeString().contains("avg_finalize"));
            });
        }
    }

    @Test
    void aggStateSharesAvgStateAndCountResultsAcrossBranches() {
        Plan plan = PlanChecker.from(connectContext)
                .analyze("select avg(d),avg(d)+1,count(*),count(d) from t1 group by rollup(a,b,c)")
                .rewrite().getPlan();
        LogicalCTEProducer<?> producer = (LogicalCTEProducer<?>) plan.collectFirst(
                node -> node instanceof LogicalCTEProducer).get();
        LogicalAggregate<?> preAggregate = (LogicalAggregate<?>) producer.collectFirst(
                node -> node instanceof LogicalAggregate).get();
        Assertions.assertEquals(3, preAggregate.getAggregateFunctions().size());
        Assertions.assertEquals(1, preAggregate.getAggregateFunctions().stream()
                .filter(CombineCombinator.class::isInstance).count());
        Assertions.assertEquals(2, preAggregate.getAggregateFunctions().stream()
                .filter(Count.class::isInstance)
                .count());
        Assertions.assertFalse(plan.treeString().contains("count_finalize"));
        Assertions.assertFalse(plan.treeString().contains("count_merge"));
    }

    @Test
    void aggStateSupportsWhitelistedBuiltins() {
        for (String expression : ImmutableList.of("stddev_samp(d)", "stddev_pop(d)",
                "var_samp(d)", "var_pop(d)", "covar_samp(d,a)", "covar_pop(d,a)",
                "avg_weighted(d,a)", "corr(d,a)", "corr_welford(d,a)", "sem(d)", "skew(d)", "kurt(d)",
                "regr_avgx(d,a)", "regr_avgy(d,a)", "regr_count(d,a)", "regr_intercept(d,a)",
                "regr_r2(d,a)", "regr_slope(d,a)", "regr_sxx(d,a)", "regr_syy(d,a)", "regr_sxy(d,a)",
                "bool_xor(d>0)",
                "retention(d>0,a>0)", "exponential_moving_average(5,d,a)")) {
            String sql = "select a,b,c,sum(d),count(*)," + expression + " from t1 group by rollup(a,b,c)";
            PlanChecker.from(connectContext).checkExplain(sql, planner -> {
                String shape = planner.getOptimizedPlan().treeString();
                Assertions.assertTrue(shape.contains("_combine"), shape);
                Assertions.assertTrue(shape.contains("_merge"), shape);
                Assertions.assertTrue(shape.contains("_finalize"), shape);
                Assertions.assertFalse(shape.contains("sum_combine"), shape);
                Assertions.assertFalse(shape.matches("(?s).*\\bcount_combine\\(.*"), shape);
            });
        }
    }

    @Test
    void aggStateRejectsBuiltinsOutsideWhitelist() {
        for (String expression : ImmutableList.of("ndv(d)", "bitmap_union_count(to_bitmap(d))",
                "group_concat(cast(d as string))", "percentile(d,0.5)", "topn(d,3)",
                "min_by(d,a)", "max_by(d,a)")) {
            String sql = "select avg(d)," + expression + " from t1 group by rollup(a,b,c)";
            Plan plan = PlanChecker.from(connectContext).analyze(sql).rewrite().getPlan();
            String shape = plan.treeString();
            Assertions.assertFalse(plan.anyMatch(node -> node instanceof LogicalCTEAnchor), shape);
            Assertions.assertFalse(shape.contains("_combine"), shape);
            Assertions.assertFalse(shape.contains("_merge"), shape);
            Assertions.assertFalse(shape.contains("_finalize"), shape);
        }
    }

    @Test
    void aggStateKeepsResultRollupWithoutStates() {
        Plan plan = PlanChecker.from(connectContext)
                .analyze("select sum(d),sum0(d),count(*),count(d),min(d),max(d),any_value(d) "
                        + "from t1 group by rollup(a,b,c)")
                .rewrite().getPlan();
        String shape = plan.treeString();
        Assertions.assertTrue(plan.anyMatch(node -> node instanceof LogicalCTEAnchor), shape);
        Assertions.assertFalse(shape.contains("_combine"), shape);
        Assertions.assertFalse(shape.contains("_merge"), shape);
        Assertions.assertFalse(shape.contains("_finalize"), shape);
    }

    @Test
    void aggStateKeepsUnsupportedQueriesUnchanged() {
        for (String sql : ImmutableList.of(
                "select avg(distinct d) from t1 group by rollup(a,b,c)",
                "select avg(d) from t1 group by rollup(a,b)",
                "select avg(d) from t1 group by grouping sets ((a,b),(b,c),(a,c),())",
                "select group_concat(cast(d as string) order by d) from t1 group by rollup(a,b,c)",
                "select orthogonal_bitmap_union_count(to_bitmap(d)) from t1 group by rollup(a,b,c)",
                "select sum_merge(sum_state(d)) from t1 group by rollup(a,b,c)")) {
            String shape = PlanChecker.from(connectContext).analyze(sql).rewrite().getPlan().treeString();
            Assertions.assertFalse(shape.contains("_combine"), shape);
        }
    }

    @Test
    void aggStatePreservesNullableGroupingOutputs() throws Exception {
        createTable("create table decompose_repeat_with_preagg.nonnull_keys ("
                + "a varchar(20) not null, b int not null, c int not null, d int not null) "
                + "distributed by hash(a) buckets 1 properties('replication_num'='1')");
        Plan plan = PlanChecker.from(connectContext)
                .analyze("select a,b,c,avg(d) from nonnull_keys group by rollup(a,b,c)")
                .rewrite().getPlan();
        LogicalRepeat<?> repeat = (LogicalRepeat<?>) plan.collectFirst(
                node -> node instanceof LogicalRepeat).get();
        LogicalCTEProducer<?> producer = (LogicalCTEProducer<?>) plan.collectFirst(
                node -> node instanceof LogicalCTEProducer).get();
        LogicalAggregate<?> preAggregate = (LogicalAggregate<?>) producer.collectFirst(
                node -> node instanceof LogicalAggregate).get();
        for (Expression key : preAggregate.getGroupByExpressions()) {
            Assertions.assertFalse(key.nullable(), key.toSql());
        }
        for (List<Expression> groupingSet : repeat.getGroupingSets()) {
            for (Expression key : groupingSet) {
                Assertions.assertTrue(key.nullable(), key.toSql());
                Slot repeatedKey = repeat.getOutput().stream().filter(key::equals).findFirst().get();
                Assertions.assertTrue(repeatedKey.nullable(), repeatedKey.toSql());
            }
        }
        Assertions.assertTrue(plan.getOutput().get(0).nullable());
        PlanChecker.from(connectContext).checkExplain(
                "select a,b,c,avg(d),avg(b),count(*) from nonnull_keys group by rollup(a,b,c)", planner -> {
                    Assertions.assertTrue(planner.getOptimizedPlan().treeString().contains("avg_finalize"));
                });
    }

    @Test
    void rewriteRollupSumShouldGenerateCteAndUnion() {
        String sql = "select a,b,c,sum(d) from t1 group by rollup(a,b,c);";
        PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .matches(logicalCTEAnchor());
    }

    @Test
    void noRewriteWhenGroupingSetsSizeLe3() {
        String sql = "select a,b,sum(d) from t1 group by rollup(a,b);";
        PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .nonMatch(logicalCTEAnchor());
    }

    @Test
    void noRewriteWhenDistinctAgg() {
        String sql = "select a,b,c,sum(distinct d) from t1 group by rollup(a,b,c);";
        PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .nonMatch(logicalCTEAnchor());
    }

    @Test
    void rewriteAvgByDefault() {
        String sql = "select a,b,c,avg(d) from t1 group by rollup(a,b,c);";
        PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .matches(logicalCTEAnchor());

    }

    @Test
    void noRewriteWhenHasGroupingScalarFunction() {
        String sql = "select a,b,c,sum(d),grouping_id(a) from t1 group by rollup(a,b,c);";
        PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .matches(logicalCTEAnchor());
    }

    @Test
    void rewriteWhenMaxGroupingSetNotFirst() {
        String sql = "select a,b,c,sum(d) from t1 group by grouping sets((a),(a,b,c),(a,b),());";
        PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .matches(logicalCTEAnchor());
    }

    @Test
    void rewriteWhenMaxGroupingSetFindMaxGroup() {
        String sql = "select a,b,c,sum(d) from t1 group by grouping sets((a,b),(c,d),(a,b,c,d),());";
        PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .matches(logicalCTEAnchor());
    }

    @Test
    public void testFindMaxGroupingSetIndex() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("findMaxGroupingSetIndex", List.class);
        method.setAccessible(true);

        // Test case 1: Empty list
        List<List<Expression>> emptyList = new ArrayList<>();
        int result = (int) method.invoke(rule, emptyList);
        Assertions.assertEquals(-1, result);

        // Test case 2: Single grouping set
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        List<List<Expression>> singleSet = ImmutableList.of(ImmutableList.of(a, b, c));
        result = (int) method.invoke(rule, singleSet);
        Assertions.assertEquals(0, result);

        // Test case 3: Max grouping set contains all others (rollup scenario)
        List<List<Expression>> rollupSets = ImmutableList.of(
                ImmutableList.of(a, b, c),  // index 0 - max
                ImmutableList.of(a, b),     // index 1
                ImmutableList.of(a),       // index 2
                ImmutableList.of()          // index 3
        );
        result = (int) method.invoke(rule, rollupSets);
        Assertions.assertEquals(0, result);

        // Test case 4: Max grouping set not at first position
        List<List<Expression>> mixedSets = ImmutableList.of(
                ImmutableList.of(a),        // index 0
                ImmutableList.of(a, b),     // index 1
                ImmutableList.of(a, b, c),  // index 2 - max
                ImmutableList.of()          // index 3
        );
        result = (int) method.invoke(rule, mixedSets);
        Assertions.assertEquals(2, result);

        // Test case 5: No grouping set contains all others
        SlotReference d = new SlotReference("d", IntegerType.INSTANCE);
        List<List<Expression>> disjointSets = ImmutableList.of(
                ImmutableList.of(a, b),     // index 0
                ImmutableList.of(c, d)      // index 1
        );
        result = (int) method.invoke(rule, disjointSets);
        Assertions.assertEquals(-1, result);

        // Test case 6: Multiple sets with same max size, should take first one
        List<List<Expression>> sameSizeSets = ImmutableList.of(
                ImmutableList.of(a, b, c),  // index 0 - first max
                ImmutableList.of(a, b, d),  // index 1 - same size
                ImmutableList.of(a, b)      // index 2
        );
        result = (int) method.invoke(rule, sameSizeSets);
        // Should return 0 if it contains all others, otherwise -1
        // In this case, (a,b,c) doesn't contain (a,b,d), so should return -1
        Assertions.assertEquals(-1, result);
    }

    @Test
    public void testGetAggFuncSlotMap() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("getAggFuncSlotMap", List.class, Map.class);
        method.setAccessible(true);

        SlotReference slot1 = new SlotReference("slot1", IntegerType.INSTANCE);
        SlotReference slot2 = new SlotReference("slot2", IntegerType.INSTANCE);
        SlotReference consumerSlot1 = new SlotReference("consumer_slot1", IntegerType.INSTANCE);
        SlotReference consumerSlot2 = new SlotReference("consumer_slot2", IntegerType.INSTANCE);

        Sum sumFunc = new Sum(slot1);
        Max maxFunc = new Max(slot2);
        Alias sumAlias = new Alias(sumFunc, "sum_alias");
        Alias maxAlias = new Alias(maxFunc, "max_alias");

        List<NamedExpression> outputExpressions = ImmutableList.of(sumAlias, maxAlias);
        Map<Slot, Slot> pToc = new HashMap<>();
        pToc.put(sumAlias.toSlot(), consumerSlot1);
        pToc.put(maxAlias.toSlot(), consumerSlot2);

        @SuppressWarnings("unchecked")
        Map<AggregateFunction, Slot> result = (Map<AggregateFunction, Slot>) method.invoke(rule, outputExpressions, pToc);

        Assertions.assertEquals(2, result.size());
        Assertions.assertEquals(consumerSlot1, result.get(sumFunc));
        Assertions.assertEquals(consumerSlot2, result.get(maxFunc));
    }

    @Test
    public void testGetNeedAddNullExpressions() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("getNeedAddNullExpressions",
                LogicalRepeat.class, List.class, int.class);
        method.setAccessible(true);

        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);

        List<List<Expression>> groupingSets = ImmutableList.of(
                ImmutableList.of(a, b, c),  // index 0 - max
                ImmutableList.of(a, b),     // index 1
                ImmutableList.of(a)         // index 2
        );

        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of());
        LogicalRepeat<Plan> repeat = new LogicalRepeat<>(
                groupingSets,
                (List) ImmutableList.of(a, b, c),
                null,
                emptyRelation);

        List<List<Expression>> newGroupingSets = ImmutableList.of(
                ImmutableList.of(a, b),
                ImmutableList.of(a)
        );

        @SuppressWarnings("unchecked")
        Set<Expression> result = (Set<Expression>) method.invoke(rule, repeat, newGroupingSets, 0);

        // c should be in the result since it's in max group but not in other groups
        Assertions.assertEquals(1, result.size());
        Assertions.assertTrue(result.contains(c));
    }

    @Test
    public void testCanOptimize() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("canOptimize", LogicalAggregate.class);
        method.setAccessible(true);

        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        SlotReference d = new SlotReference("d", IntegerType.INSTANCE);

        // Test case 1: Valid rollup with Sum
        List<List<Expression>> groupingSets = ImmutableList.of(
                ImmutableList.of(a, b, c, d),
                ImmutableList.of(a, b, c),
                ImmutableList.of(a, b),
                ImmutableList.of(a),
                ImmutableList.of()
        );
        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of());
        LogicalRepeat<Plan> repeat = new LogicalRepeat<>(
                groupingSets,
                (List) ImmutableList.of(a, b, c, d),
                null,
                emptyRelation);
        Sum sumFunc = new Sum(d);
        Alias sumAlias = new Alias(sumFunc, "sum_d");
        LogicalAggregate<Plan> aggregate = new LogicalAggregate<>(
                ImmutableList.of(a, b, c, d),
                ImmutableList.of(a, b, c, d, sumAlias),
                repeat);

        int result = (int) method.invoke(rule, aggregate);
        Assertions.assertEquals(0, result);

        // Test case 2: Child is not LogicalRepeat
        LogicalAggregate<Plan> aggregateWithNonRepeat = new LogicalAggregate<>(
                ImmutableList.of(a),
                ImmutableList.of(a, sumAlias),
                emptyRelation);
        result = (int) method.invoke(rule, aggregateWithNonRepeat);
        Assertions.assertEquals(-1, result);

        // Test case 3: AVG supports state rollup by default
        org.apache.doris.nereids.trees.expressions.functions.agg.Avg avgFunc =
                new org.apache.doris.nereids.trees.expressions.functions.agg.Avg(d);
        Alias avgAlias = new Alias(avgFunc, "avg_d");
        LogicalAggregate<Plan> aggregateWithAvg = new LogicalAggregate<>(
                ImmutableList.of(a, b, c, d),
                ImmutableList.of(a, b, c, d, avgAlias),
                repeat);
        result = (int) method.invoke(rule, aggregateWithAvg);
        Assertions.assertEquals(0, result);

        // Test case 4: Grouping sets size <= 3
        List<List<Expression>> smallGroupingSets = ImmutableList.of(
                ImmutableList.of(a, b),
                ImmutableList.of(a),
                ImmutableList.of()
        );
        LogicalRepeat<Plan> smallRepeat = new LogicalRepeat<>(
                smallGroupingSets,
                (List) ImmutableList.of(a, b),
                null,
                emptyRelation);
        LogicalAggregate<Plan> aggregateWithSmallRepeat = new LogicalAggregate<>(
                ImmutableList.of(a, b),
                ImmutableList.of(a, b, sumAlias),
                smallRepeat);
        result = (int) method.invoke(rule, aggregateWithSmallRepeat);
        Assertions.assertEquals(-1, result);
    }

    @Test
    public void testConstructUnion() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("constructUnion",
                org.apache.doris.nereids.trees.plans.logical.LogicalPlan.class,
                org.apache.doris.nereids.trees.plans.logical.LogicalPlan.class,
                LogicalAggregate.class);
        method.setAccessible(true);

        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Sum sumFunc = new Sum(b);
        Alias sumAlias = new Alias(sumFunc, "sum_b");

        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of());
        List<List<Expression>> groupingSets = ImmutableList.of(
                ImmutableList.of(a, b),
                ImmutableList.of(a),
                ImmutableList.of()
        );
        SlotReference groupingId = new SlotReference("grouping_id", IntegerType.INSTANCE);
        LogicalRepeat<Plan> repeat = new LogicalRepeat<>(
                groupingSets,
                (List) ImmutableList.of(a, b),
                groupingId,
                RepeatType.GROUPING_SETS,
                emptyRelation);
        LogicalAggregate<Plan> aggregate = new LogicalAggregate<>(
                ImmutableList.of(a, b, groupingId),
                ImmutableList.of(a, b, sumAlias, groupingId),
                repeat);

        LogicalProject<Plan> project = new LogicalProject<>(
                ImmutableList.of(a, b, sumAlias.toSlot(), groupingId),
                aggregate);
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                new CTEId(1), "", new LogicalCTEProducer<>(new CTEId(1), emptyRelation));

        LogicalUnion result = (LogicalUnion) method.invoke(rule, project, consumer, aggregate);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(2, result.children().size());
        Assertions.assertTrue(result.getOutputSet().contains(groupingId));
        Assertions.assertTrue(aggregate.getOutputSet().containsAll(result.getOutputSet()));
    }

    @Test
    public void testConstructProducer() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("constructProducer",
                LogicalAggregate.class, int.class, DistinctSelectorContext.class, Map.class, ConnectContext.class, Map.class);
        method.setAccessible(true);

        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        SlotReference d = new SlotReference("d", IntegerType.INSTANCE);

        List<List<Expression>> groupingSets = ImmutableList.of(
                ImmutableList.of(a, b, c, d),  // index 0 - max
                ImmutableList.of(a, b, c),
                ImmutableList.of(a, b),
                ImmutableList.of(a),
                ImmutableList.of()
        );
        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of());
        LogicalRepeat<Plan> repeat = new LogicalRepeat<>(
                groupingSets,
                (List) ImmutableList.of(a, b, c, d),
                RepeatType.GROUPING_SETS,
                emptyRelation);
        Sum sumFunc = new Sum(d);
        Alias sumAlias = new Alias(sumFunc, "sum_d");
        LogicalAggregate<Plan> aggregate = new LogicalAggregate<>(
                ImmutableList.of(a, b, c, d),
                ImmutableList.of(a, b, c, d, sumAlias),
                repeat);

        Map<Slot, Slot> preToCloneSlotMap = new HashMap<>();
        LogicalCTEProducer<LogicalAggregate<Plan>> result = (LogicalCTEProducer<LogicalAggregate<Plan>>)
                method.invoke(rule, aggregate, 0, ctx, preToCloneSlotMap, connectContext, new HashMap<>());

        Assertions.assertNotNull(result);
        Assertions.assertNotNull(result.child());
        Assertions.assertInstanceOf(LogicalAggregate.class, result.child());
    }

    @Test
    public void testConstructRepeat() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("constructRepeat",
                LogicalRepeat.class,
                org.apache.doris.nereids.trees.plans.logical.LogicalPlan.class,
                List.class,
                List.class,
                Map.class,
                List.class);
        method.setAccessible(true);

        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        SlotReference consumerA = new SlotReference("consumer_a", IntegerType.INSTANCE);
        SlotReference consumerB = new SlotReference("consumer_b", IntegerType.INSTANCE);
        SlotReference consumerC = new SlotReference("consumer_c", IntegerType.INSTANCE);

        List<List<Expression>> originalGroupingSets = ImmutableList.of(
                ImmutableList.of(a, b, c),
                ImmutableList.of(a, b),
                ImmutableList.of(a)
        );
        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of());
        LogicalRepeat<Plan> originalRepeat = new LogicalRepeat<>(
                originalGroupingSets,
                (List) ImmutableList.of(a, b, c),
                new SlotReference("grouping_id", IntegerType.INSTANCE),
                RepeatType.GROUPING_SETS,
                emptyRelation);

        List<List<Expression>> newGroupingSets = ImmutableList.of(
                ImmutableList.of(a, b),
                ImmutableList.of(a)
        );

        Map<Slot, Slot> producerToConsumerSlotMap = new HashMap<>();
        producerToConsumerSlotMap.put(a, consumerA);
        producerToConsumerSlotMap.put(b, consumerB);
        producerToConsumerSlotMap.put(c, consumerC);

        LogicalCTEConsumer consumer = new LogicalCTEConsumer(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                new CTEId(1), "", new LogicalCTEProducer<>(new CTEId(1), emptyRelation));
        List<NamedExpression> groupingFunctionSlots = new ArrayList<>();
        LogicalRepeat<Plan> result = (LogicalRepeat<Plan>) method.invoke(rule,
                originalRepeat, consumer, newGroupingSets, ImmutableList.of(1L, 3L),
                producerToConsumerSlotMap, groupingFunctionSlots);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(2, result.getGroupingSets().size());
        Assertions.assertTrue(groupingFunctionSlots.isEmpty());
        Assertions.assertEquals(ImmutableList.of(1L, 3L), result.getGroupingIdValues().get());
        Assertions.assertFalse(result.getGroupingId().get().nullable());
    }

    @Test
    public void testDirectChildUsesGroupingScalarValuesFromResidualRepeat() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("getDirectChild",
                LogicalCTEConsumer.class, List.class, List.class, int.class);
        method.setAccessible(true);

        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        SlotReference d = new SlotReference("d", IntegerType.INSTANCE);
        SlotReference e = new SlotReference("e", IntegerType.INSTANCE);
        Alias groupingE = new Alias(new Grouping(e), "grouping_e");
        Alias groupingId = new Alias(new GroupingId(a, b, c, d, e), "grouping_id_abcde");
        List<List<Expression>> groupingSets = ImmutableList.of(
                ImmutableList.of(a, b, c, d),
                ImmutableList.of(a, b, c),
                ImmutableList.of(a, b),
                ImmutableList.of(a),
                ImmutableList.of()
        );
        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of());
        LogicalRepeat<Plan> repeat = new LogicalRepeat<>(groupingSets,
                ImmutableList.of(a, b, c, d, e, groupingE, groupingId),
                new SlotReference("internal_grouping_id", IntegerType.INSTANCE, false),
                ImmutableList.of(1L, 3L, 7L, 15L, 31L), RepeatType.ROLLUP, emptyRelation);

        LogicalCTEConsumer consumer = new LogicalCTEConsumer(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                new CTEId(1), "", new LogicalCTEProducer<>(new CTEId(1), emptyRelation));
        LogicalProject<Plan> directChild = (LogicalProject<Plan>) method.invoke(rule,
                consumer, ImmutableList.of(), repeat.computeGroupingFunctionsValues(), 0);

        List<NamedExpression> projects = directChild.getProjects();
        Assertions.assertEquals(3, projects.size());
        Assertions.assertEquals(1L, ((BigIntLiteral) projects.get(0).child(0)).getValue());
        Assertions.assertEquals(1L, ((BigIntLiteral) projects.get(1).child(0)).getValue());
        Assertions.assertEquals(1L, ((BigIntLiteral) projects.get(2).child(0)).getValue());
    }

    @Test
    public void testChoosePreAggShuffleKeyPartitionExprs() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("choosePreAggShuffleKeyPartitionExprs",
                LogicalRepeat.class, int.class, List.class, org.apache.doris.qe.ConnectContext.class);
        method.setAccessible(true);

        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);

        List<Expression> maxGroupByList = ImmutableList.of(a, b, c);
        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(
                org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of());
        List<List<Expression>> groupingSets = ImmutableList.of(
                ImmutableList.of(a, b, c),
                ImmutableList.of(a, b),
                ImmutableList.of(a)
        );
        LogicalRepeat<Plan> repeatRollup = new LogicalRepeat<>(
                groupingSets,
                (List) ImmutableList.of(a, b, c),
                null,
                RepeatType.ROLLUP,
                emptyRelation);
        LogicalRepeat<Plan> repeatGroupingSets = new LogicalRepeat<>(
                groupingSets,
                (List) ImmutableList.of(a, b, c),
                new SlotReference("grouping_id", IntegerType.INSTANCE),
                RepeatType.GROUPING_SETS,
                emptyRelation);
        LogicalRepeat<Plan> repeatCube = new LogicalRepeat<>(
                groupingSets,
                (List) ImmutableList.of(a, b, c),
                new SlotReference("grouping_id", IntegerType.INSTANCE),
                RepeatType.CUBE,
                emptyRelation);

        // Case 1: Session variable decomposeRepeatShuffleIndexInMaxGroup = 0, should return third expr
        connectContext.getSessionVariable().decomposeRepeatShuffleIndexInMaxGroup = 2;
        @SuppressWarnings("unchecked")
        Optional<List<Expression>> result2 = (Optional<List<Expression>>) method.invoke(
                rule, repeatRollup, 0, maxGroupByList, connectContext);
        Assertions.assertTrue(result2.isPresent());
        Assertions.assertEquals(1, result2.get().size());
        Assertions.assertEquals(c, result2.get().get(0));

        // Case 2: Session variable = -1 (default), fall through to repeat-type logic (may be empty if no stats)
        connectContext.getSessionVariable().decomposeRepeatShuffleIndexInMaxGroup = -1;
        @SuppressWarnings("unchecked")
        Optional<List<Expression>> resultDefault = (Optional<List<Expression>>) method.invoke(
                rule, repeatRollup, 0, maxGroupByList, connectContext);
        // With no column stats, chooseByRollupPrefixThenNdv typically returns empty
        Assertions.assertEquals(resultDefault, Optional.empty());

        // Case 3: Session variable out of range (>= size), should not use index, fall through
        connectContext.getSessionVariable().decomposeRepeatShuffleIndexInMaxGroup = 10;
        @SuppressWarnings("unchecked")
        Optional<List<Expression>> resultOutOfRange = (Optional<List<Expression>>) method.invoke(
                rule, repeatRollup, 0, maxGroupByList, connectContext);
        Assertions.assertEquals(resultOutOfRange, Optional.empty());

        // Case 4: RepeatType GROUPING_SETS and CUBE (smoke test, result depends on stats)
        connectContext.getSessionVariable().decomposeRepeatShuffleIndexInMaxGroup = -1;
        @SuppressWarnings("unchecked")
        Optional<List<Expression>> resultGs = (Optional<List<Expression>>) method.invoke(
                rule, repeatGroupingSets, 0, maxGroupByList, connectContext);
        Assertions.assertEquals(resultGs, Optional.empty());

        // Case 5: RepeatType GROUPING_SETS and CUBE (smoke test, result depends on stats)
        connectContext.getSessionVariable().decomposeRepeatShuffleIndexInMaxGroup = -1;
        @SuppressWarnings("unchecked")
        Optional<List<Expression>> resultCb = (Optional<List<Expression>>) method.invoke(
                rule, repeatCube, 0, maxGroupByList, connectContext);
        Assertions.assertEquals(resultCb, Optional.empty());

        // Restore default
        connectContext.getSessionVariable().decomposeRepeatShuffleIndexInMaxGroup = -1;
    }

    /** Helper: build Statistics with column ndv for given expressions. */
    private static Statistics statsWithNdv(Map<Expression, Double> exprToNdv, int rows) {
        Map<Expression, ColumnStatistic> map = new HashMap<>();
        for (Map.Entry<Expression, Double> e : exprToNdv.entrySet()) {
            ColumnStatistic col = new ColumnStatisticBuilder(1)
                    .setNdv(e.getValue())
                    .setAvgSizeByte(4)
                    .setNumNulls(0)
                    .setMinValue(0)
                    .setMaxValue(100)
                    .setIsUnknown(false)
                    .setUpdatedTime("")
                    .setHotValues(new HashMap<>())
                    .build();
            map.put(e.getKey(), col);
        }
        return new Statistics(rows, map);
    }

    @Test
    public void testChooseByAppearanceThenNdv() throws Exception {
        Method method = rule.getClass().getDeclaredMethod("chooseByAppearanceThenNdv",
                List.class, int.class, List.class, Statistics.class, int.class);
        method.setAccessible(true);

        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        List<Expression> candidates = ImmutableList.of(a, b, c);

        // grouping sets: index 0 = max (a,b,c), index 1 = (a,b), index 2 = (a)
        // non-max: (a,b) and (a). a appears 2, b appears 1, c appears 3.
        List<List<Expression>> groupingSets = ImmutableList.of(
                ImmutableList.of(a, b, c),
                ImmutableList.of(a, c),
                ImmutableList.of(c)
        );

        Map<Expression, Double> exprToNdv = new HashMap<>();
        exprToNdv.put(a, 4000.0);
        exprToNdv.put(b, 60000.0);
        exprToNdv.put(c, 20000.0);
        Statistics stats = statsWithNdv(exprToNdv, 60000);

        @SuppressWarnings("unchecked")
        Optional<Expression> chosen = (Optional<Expression>) method.invoke(
                rule, groupingSets, -1, candidates, stats, 15);
        Assertions.assertTrue(chosen.isPresent());
        Assertions.assertEquals(c, chosen.get());

        // When no candidate has ndv > totalInstanceNum, return empty
        @SuppressWarnings("unchecked")
        Optional<Expression> empty = (Optional<Expression>) method.invoke(
                rule, groupingSets, -1, candidates, stats, 7000);
        Assertions.assertFalse(empty.isPresent());

        @SuppressWarnings("unchecked")
        Optional<Expression> chosen2 = (Optional<Expression>) method.invoke(
                rule, groupingSets, -1, candidates, stats, 50);
        Assertions.assertTrue(chosen2.isPresent());
        Assertions.assertEquals(c, chosen2.get());

        // inputStats null -> chooseByNdv returns empty for every group -> empty
        @SuppressWarnings("unchecked")
        Optional<Expression> emptyNullStats = (Optional<Expression>) method.invoke(
                rule, groupingSets, -1, candidates, null, 50);
        Assertions.assertFalse(emptyNullStats.isPresent());
    }
}
