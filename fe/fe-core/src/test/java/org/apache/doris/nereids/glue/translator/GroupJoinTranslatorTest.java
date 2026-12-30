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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.analysis.ExplainOptions;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.AggregateExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.plans.algebra.Aggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.util.GroupJoinFusionUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.GroupJoinNode;
import org.apache.doris.planner.HashJoinNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.Planner;
import org.apache.doris.thrift.TExpr;
import org.apache.doris.thrift.TGroupJoinAggSide;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class GroupJoinTranslatorTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        createDatabase("group_join_translator_test");
        createTable("CREATE TABLE group_join_translator_test.t (k INT, v INT, s VARCHAR(16), d DOUBLE) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 3 "
                + "PROPERTIES('replication_num' = '1')");
        connectContext.getSessionVariable().aggPhase = 1;
    }

    @Test
    void testForceSpillAloneDisablesGroupJoin() throws Exception {
        String query = "EXPLAIN SELECT /*+ SET_VAR(experimental_enable_group_join_fusion=true, "
                + "enable_spill=false, enable_force_spill=%s) */ l.k, SUM(l.v + r.v) "
                + "FROM group_join_translator_test.t l "
                + "JOIN [shuffle] group_join_translator_test.t r ON l.k = r.k GROUP BY l.k";
        String fused = getSQLPlanOrErrorMsg(String.format(query, false));
        Assertions.assertTrue(fused.contains("VGROUP JOIN"), fused);
        String fallback = getSQLPlanOrErrorMsg(String.format(query, true));
        Assertions.assertFalse(fallback.contains("VGROUP JOIN"), fallback);
        Assertions.assertTrue(fallback.contains("VHASH JOIN"), fallback);
    }

    @Test
    void testBuildLiteralUsesJoinedBatch() throws Exception {
        String query = "EXPLAIN SELECT /*+ SET_VAR(experimental_enable_group_join_fusion=true, "
                + "enable_spill=false, enable_force_spill=false, runtime_filter_mode='OFF', "
                + "disable_join_reorder=true) */ l.k, GROUP_CONCAT(r.s, '|'), SUM(r.v), GROUP_CONCAT(l.s, '|') "
                + "FROM group_join_translator_test.t l "
                + "JOIN [shuffle] group_join_translator_test.t r ON l.k = r.k GROUP BY l.k";
        List<GroupJoinNode> joins = getSQLPlanner(query).getFragments().stream()
                .flatMap(fragment -> fragment.getPlanRoot()
                        .<GroupJoinNode>collectInCurrentFragment(GroupJoinNode.class::isInstance).stream())
                .collect(Collectors.toList());
        Assertions.assertEquals(1, joins.size());
        Assertions.assertEquals(List.of(TGroupJoinAggSide.JOINED, TGroupJoinAggSide.BUILD,
                TGroupJoinAggSide.PROBE), joins.get(0).getAggSides());
    }

    @Test
    void testSharedComputedInputKeepsProjection() throws Exception {
        String query = "EXPLAIN SELECT /*+ SET_VAR(experimental_enable_group_join_fusion=true, "
                + "enable_spill=false, enable_force_spill=false, enable_aggregate_cse=true) */ l.k, "
                + "MAX(%s) AS hi, MIN(%s) AS lo "
                + "FROM group_join_translator_test.t l "
                + "JOIN [shuffle] group_join_translator_test.t r ON l.k = r.k GROUP BY l.k";
        String expr = "regexp_replace(concat(l.s, r.s), '[0-9]+', 'x')";
        Planner planner = getSQLPlanner(String.format(query, expr, expr));
        String explain = planner.getExplainString(new ExplainOptions(false, false, false));
        List<HashJoinNode> joins = planner.getFragments().stream()
                .flatMap(fragment -> fragment.getPlanRoot()
                        .<HashJoinNode>collectInCurrentFragment(HashJoinNode.class::isInstance).stream())
                .collect(Collectors.toList());
        Assertions.assertEquals(1, joins.size(), explain);
        Assertions.assertEquals(1, joins.get(0).getProjectList().stream()
                .filter(e -> e instanceof FunctionCallExpr
                        && ((FunctionCallExpr) e).getFnName().getFunction().equalsIgnoreCase("regexp_replace"))
                .count(), explain);

        String singleUse = getSQLPlanOrErrorMsg(String.format(query, expr, "l.s"));
        Assertions.assertTrue(singleUse.contains("VGROUP JOIN"), singleUse);
        String sharedSlot = getSQLPlanOrErrorMsg(String.format(query, "r.s", "r.s"));
        Assertions.assertTrue(sharedSlot.contains("VGROUP JOIN"), sharedSlot);
    }

    @Test
    void testRepeatedArgumentKeepsProjection() throws Exception {
        String query = "EXPLAIN SELECT /*+ SET_VAR(experimental_enable_group_join_fusion=true, "
                + "enable_spill=false, enable_force_spill=false, enable_aggregate_cse=true) */ l.k, "
                + "COVAR_SAMP(%1$s, %1$s) FROM group_join_translator_test.t l "
                + "JOIN [shuffle] group_join_translator_test.t r ON l.k = r.k GROUP BY l.k";
        String expr = "length(regexp_replace(concat(l.s, r.s), '[0-9]+', 'x'))";
        Planner planner = getSQLPlanner(String.format(query, expr));
        String explain = planner.getExplainString(new ExplainOptions(false, false, false));
        Assertions.assertTrue(explain.contains("VHASH JOIN"), explain);
        Assertions.assertEquals(1, countRegexCalls(planNodes(planner)
                .filter(TPlanNode::isSetProjections).flatMap(node -> node.getProjections().stream())), explain);
        // Use a DOUBLE column so COVAR_SAMP needs no implicit cast.
        String raw = getSQLPlanOrErrorMsg(String.format(query, "l.d"));
        Assertions.assertTrue(raw.contains("VGROUP JOIN"), raw);
    }

    @Test
    void testSharedSubexpressionKeepsIntermediateProjection() throws Exception {
        String expr = "regexp_replace(concat(l.s, r.s), '[0-9]+', 'x')";
        String query = "EXPLAIN SELECT /*+ SET_VAR(experimental_enable_group_join_fusion=true, "
                + "enable_spill=false, enable_force_spill=false, enable_aggregate_cse=true) */ l.k, "
                + "MAX(concat(" + expr + ", l.s)), MIN(concat(" + expr + ", r.s)) "
                + "FROM group_join_translator_test.t l "
                + "JOIN [shuffle] group_join_translator_test.t r ON l.k = r.k GROUP BY l.k";
        Planner planner = getSQLPlanner(query);
        String explain = planner.getExplainString(new ExplainOptions(false, false, false));
        Assertions.assertTrue(explain.contains("VHASH JOIN"), explain);
        assertSharedRegex(planner, explain);
    }

    @Test
    void testReorderedGroupJoinPreservesOuterTopN() throws Exception {
        String query = "EXPLAIN SELECT /*+ SET_VAR(experimental_enable_group_join_fusion=true, "
                + "enable_spill=false, enable_force_spill=false, push_topn_to_agg=true) */ k, MAX(c) "
                + "FROM (SELECT r.v, r.k, COUNT(*) AS c FROM group_join_translator_test.t l "
                + "JOIN [shuffle] group_join_translator_test.t r ON l.k = r.k AND l.v = r.v "
                + "GROUP BY r.v, r.k) t GROUP BY k ORDER BY k LIMIT 1";
        Planner planner = getSQLPlanner(query);
        String explain = planner.getExplainString(new ExplainOptions(false, false, false));
        Assertions.assertTrue(explain.contains("VGROUP JOIN"), explain);
        List<TPlanNode> aggregates = planNodes(planner).filter(TPlanNode::isSetAggNode).collect(Collectors.toList());
        Assertions.assertEquals(1, aggregates.size(), explain);
        Assertions.assertTrue(aggregates.get(0).getAggNode().isSetAggSortInfoByGroupKey(), explain);
        Assertions.assertEquals(1, aggregates.get(0).getLimit(), explain);
    }

    @Test
    void testReorderedGroupJoinPreservesOuterProjection() throws Exception {
        String expr = "regexp_replace(mx, '[0-9]', 'x')";
        String query = "EXPLAIN SELECT /*+ SET_VAR(experimental_enable_group_join_fusion=true, "
                + "enable_spill=false, enable_force_spill=false) */ " + expr + ", concat(" + expr + ", '!') "
                + "FROM (SELECT r.v, r.k, MAX(r.s) AS mx FROM group_join_translator_test.t l "
                + "JOIN [shuffle] group_join_translator_test.t r ON l.k = r.k AND l.v = r.v "
                + "GROUP BY r.v, r.k) t";
        Planner planner = getSQLPlanner(query);
        String explain = planner.getExplainString(new ExplainOptions(false, false, false));
        Assertions.assertTrue(explain.contains("VGROUP JOIN"), explain);
        assertSharedRegex(planner, explain);
    }

    private Stream<TPlanNode> planNodes(Planner planner) {
        return planner.getFragments().stream()
                .flatMap(fragment -> fragment.getPlanRoot().treeToThrift().getNodes().stream());
    }

    private long countRegexCalls(Stream<TExpr> expressions) {
        return expressions.flatMap(expr -> expr.getNodes().stream())
                .filter(node -> node.isSetFn() && node.getFn().getName().getFunctionName().equals("regexp_replace"))
                .count();
    }

    private void assertSharedRegex(Planner planner, String explain) {
        List<TPlanNode> projections = planNodes(planner).filter(TPlanNode::isSetIntermediateProjectionsList)
                .collect(Collectors.toList());
        Assertions.assertEquals(1, projections.size(), explain);
        TPlanNode project = projections.get(0);
        Assertions.assertEquals(1, countRegexCalls(project.getIntermediateProjectionsList().stream()
                .flatMap(List::stream)), explain);
        Assertions.assertEquals(0, countRegexCalls(project.getProjections().stream()), explain);
    }

    @Test
    void testEqualAggregatesAfterProjectInliningKeepBothOutputSlots() throws Exception {
        assertAggregateOutputAlignment(true);
    }

    @Test
    void testSharedAggregateExpressionKeepsBothOutputSlots() throws Exception {
        assertAggregateOutputAlignment(false);
    }

    private void assertAggregateOutputAlignment(boolean inlineProject) throws Exception {
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze("SELECT l.k, SUM(l.v + r.v) "
                        + "FROM group_join_translator_test.t l "
                        + "JOIN [shuffle] group_join_translator_test.t r ON l.k = r.k GROUP BY l.k")
                .rewrite()
                .optimize();
        PhysicalPlan plan = checker.getBestPlanTree();
        Assertions.assertTrue(plan.anyMatch(PhysicalHashAggregate.class::isInstance), plan.treeString());
        PhysicalHashAggregate<?> aggregate = plan.<PhysicalHashAggregate<?>>collect(
                PhysicalHashAggregate.class::isInstance).iterator().next();
        PhysicalHashJoin<?, ?> join = plan.<PhysicalHashJoin<?, ?>>collect(
                PhysicalHashJoin.class::isInstance).iterator().next();
        Slot key = (Slot) aggregate.getGroupByExpressions().get(0);
        Slot leftValue = join.left().getOutput().stream()
                .filter(slot -> slot.getName().equals("v")).findFirst().get();
        Slot rightValue = join.right().getOutput().stream()
                .filter(slot -> slot.getName().equals("v")).findFirst().get();
        // Two aliases of a raw slot can be inlined without duplicating a computed projection.
        Alias x = new Alias(leftValue, "x");
        Alias y = new Alias(leftValue, "y");
        AggregateExpression sum = new AggregateExpression(
                new Sum(new Add(inlineProject ? x.toSlot() : leftValue, rightValue)), AggregateParam.GLOBAL_RESULT);
        Alias sx = new Alias(sum, "sx");
        Alias count = new Alias(new AggregateExpression(new Count(), AggregateParam.GLOBAL_RESULT), "cnt");
        Alias sy = new Alias(inlineProject
                ? new AggregateExpression(new Sum(new Add(y.toSlot(), rightValue)), AggregateParam.GLOBAL_RESULT)
                : sum, "sy");
        Aggregate<?> translatedAggregate = aggregate.withAggOutput(List.of(key, sx, count, sy));
        if (inlineProject) {
            // Pin the reduced physical shape: SQL rewrites may otherwise merge x and y before fusion.
            PhysicalProject<?> project = new PhysicalProject<>(List.of(key, x, y, rightValue), null, join);
            Assertions.assertNotEquals(x.getExprId(), y.getExprId());
            Assertions.assertNotEquals(sx.child(), sy.child());
            translatedAggregate = GroupJoinFusionUtils.inlineJoinBasedProject(translatedAggregate, project);
            Assertions.assertNotNull(translatedAggregate);
        }
        Assertions.assertNotEquals(sx.getExprId(), sy.getExprId());
        Assertions.assertEquals(translatedAggregate.getOutputExpressions().get(1).child(0),
                translatedAggregate.getOutputExpressions().get(3).child(0));
        Assertions.assertNotNull(GroupJoinFusionUtils.alignedConjunctsForGroupJoin(
                translatedAggregate, null, join));

        PlanTranslatorContext context = new PlanTranslatorContext(checker.getCascadesContext());
        PhysicalPlanTranslator translator = new PhysicalPlanTranslator(context);
        Method translate = PhysicalPlanTranslator.class.getDeclaredMethod("translateToGroupJoinNode",
                Aggregate.class, PhysicalHashJoin.class, PlanTranslatorContext.class);
        translate.setAccessible(true);
        PlanFragment fragment = (PlanFragment) translate.invoke(translator, translatedAggregate, join, context);
        GroupJoinNode node = (GroupJoinNode) fragment.getPlanRoot();

        Assertions.assertEquals(3, node.getAggregateFunctions().size());
        Assertions.assertEquals(List.of(TGroupJoinAggSide.JOINED, TGroupJoinAggSide.PROBE,
                TGroupJoinAggSide.JOINED), node.getAggSides());
        TupleDescriptor output = context.getDescTable().getTupleDesc(node.getOutputTupleIds().get(0));
        Assertions.assertEquals(List.of(key.getExprId(), sx.getExprId(), count.getExprId(), sy.getExprId()),
                output.getSlots().stream().map(slot -> context.findExprId(slot.getId()))
                        .collect(Collectors.toList()));
        Assertions.assertEquals(3, node.treeToThrift().getNodes().get(0)
                .getGroupJoinNode().getAggregateFunctionsSize());
    }
}
