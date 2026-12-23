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

import org.apache.doris.analysis.JoinOperator;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.nereids.datasets.ssb.SSBTestBase;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.processor.post.PlanPostProcessor;
import org.apache.doris.nereids.processor.post.PlanPostProcessors;
import org.apache.doris.nereids.processor.post.RuntimeFilterContext;
import org.apache.doris.nereids.processor.post.RuntimeFilterGenerator;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.RuntimeFilter;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.ExchangeNode;
import org.apache.doris.planner.HashJoinNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.planner.RecursiveCteNode;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.planner.UnionNode;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TExprOpcode;
import org.apache.doris.thrift.TRuntimeFilterDesc;
import org.apache.doris.thrift.TRuntimeFilterType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/** Exercises RF generation, real exchange translation, slot binding and fragment registration together. */
public class RuntimeFilterExchangeTest extends SSBTestBase {
    private static final String SHUFFLE_JOIN = "select lo_custkey from lineorder"
            + " join [shuffle] customer on lo_custkey = c_custkey";

    @Override
    public void runBeforeAll() throws Exception {
        super.runBeforeAll();
        connectContext.getSessionVariable().setRuntimeFilterMode("GLOBAL");
        connectContext.getSessionVariable().setRuntimeFilterType(TRuntimeFilterType.IN.getValue());
        connectContext.getSessionVariable().setEnableRuntimeFilterPrune(false);
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = false;
    }

    @BeforeEach
    void enableExchangeFilters() {
        connectContext.getSessionVariable().enableRuntimeFilterOnExchange = true;
    }

    @AfterEach
    void resetExchangeFilters() {
        connectContext.getSessionVariable().enableRuntimeFilterOnExchange = false;
    }

    @Test
    void testShuffleRegistersRemoteExchangeAndScanTargets() {
        TranslatedPlan plan = translate(SHUFFLE_JOIN);
        Assertions.assertEquals(1, plan.filters.getLegacyFilters().size());
        org.apache.doris.planner.RuntimeFilter filter = plan.filters.getLegacyFilters().get(0);
        TRuntimeFilterDesc desc = filter.toThrift();
        Assertions.assertTrue(desc.has_remote_targets);
        Assertions.assertFalse(desc.has_local_targets);
        Assertions.assertTrue(plan.exchangeTargets().size() > 0);
        Assertions.assertTrue(desc.planId_to_target_expr.size() > plan.exchangeTargets().size());
        Assertions.assertTrue(filter.getBuilderNode().getFragment().getTargetRuntimeFilterIds()
                .contains(filter.getFilterId()));
        plan.checkExchangeBindings();
    }

    @Test
    void testDisabledByDefaultAndKeepsScanFilters() {
        Assertions.assertFalse(new SessionVariable().enableRuntimeFilterOnExchange);
        Assertions.assertTrue(connectContext.getSessionVariable().toThrift().isEnableRuntimeFilterOnExchange());
        connectContext.getSessionVariable().enableRuntimeFilterOnExchange = false;
        Assertions.assertFalse(connectContext.getSessionVariable().toThrift().isEnableRuntimeFilterOnExchange());
        TranslatedPlan plan = translate(SHUFFLE_JOIN);
        Assertions.assertEquals(1, plan.filters.getLegacyFilters().size());
        Assertions.assertTrue(plan.exchangeTargets().isEmpty());
        Assertions.assertTrue(plan.filters.getNereidsRuntimeFilter().stream()
                .allMatch(filter -> filter.getExchangeTargets().isEmpty()));
    }

    @Test
    void testAliasBelowExchangeUsesBoundaryExpression() {
        TranslatedPlan plan = translate("select x, y from (select lo_custkey + 1 as x, lo_partkey + 1 as y"
                + " from lineorder) t join [shuffle] customer on x = c_custkey");
        Assertions.assertEquals(1, plan.exchangeTargets().size());
        ExchangeTarget target = plan.exchangeTargets().get(0);
        Assertions.assertEquals(2, target.filter.planId_to_target_expr.size());
        Map<String, SlotDescriptor> inputs = target.exchange.getTupleIds().stream()
                .flatMap(tuple -> plan.context.getTupleDesc(tuple).getSlots().stream())
                .collect(Collectors.toMap(SlotDescriptor::getLabel, slot -> slot));
        Assertions.assertTrue(inputs.containsKey("x") && inputs.containsKey("y"), inputs.keySet().toString());
        Assertions.assertEquals(inputs.get("x").getType(), inputs.get("y").getType());
        int receiverId = target.exchange.getId().asInt();
        List<TExprNode> receiver = target.filter.planId_to_target_expr.get(receiverId).nodes;
        Assertions.assertEquals(1, receiver.size());
        Assertions.assertEquals(TExprNodeType.SLOT_REF, receiver.get(0).node_type);
        Assertions.assertEquals(inputs.get("x").getId().asInt(), receiver.get(0).slot_ref.slot_id);

        int scanId = target.filter.planId_to_target_expr.keySet().stream()
                .filter(id -> id != receiverId).findFirst().orElseThrow();
        ScanNode scan = (ScanNode) plan.nodes.get(scanId);
        SlotDescriptor key = scan.getTupleDesc().getSlots().stream()
                .filter(slot -> "lo_custkey".equals(slot.getLabel())).findFirst().orElseThrow();
        List<TExprNode> computation = target.filter.planId_to_target_expr.get(scanId).nodes.stream()
                .filter(node -> node.node_type != TExprNodeType.CAST_EXPR).collect(Collectors.toList());
        Assertions.assertEquals(3, computation.size(), computation.toString());
        Assertions.assertEquals(TExprOpcode.ADD, computation.get(0).opcode);
        Assertions.assertEquals(key.getId().asInt(), computation.get(1).slot_ref.slot_id);
        Assertions.assertEquals(1, computation.get(2).int_literal.value);
        Assertions.assertTrue(plan.filters.getNereidsRuntimeFilter().stream()
                .anyMatch(filter -> !(filter.getTargetExpression() instanceof Slot)
                        && filter.getExchangeTargets().values().stream().anyMatch(Slot.class::isInstance)));
        plan.checkExchangeBindings();
    }

    @Test
    void testNullSafeJoinDoesNotDropNullsAtUnionExchange() throws Exception {
        createTable("create table if not exists rf_nullable (id int not null, k int null)"
                + " duplicate key(id) distributed by hash(id) buckets 3 properties('replication_num'='1')");
        SessionVariable session = connectContext.getSessionVariable();
        boolean decoupled = session.enableDecoupledRuntimeFilter;
        long minRows = session.minDecoupledRfTargetRows;
        try {
            session.enableDecoupledRuntimeFilter = true;
            session.minDecoupledRfTargetRows = 0;
            String sql = "select b.k from lineorder join [broadcast] rf_nullable b on lo_custkey = b.id"
                    + " join [shuffle] (select lo_partkey as k from lineorder union all select cast(null as int)) u"
                    + " on b.k %s u.k where b.id > 0";
            // Ordinary equality can still filter the right subtree using the lower join's build.
            TranslatedPlan ordinary = translate(String.format(sql, "="));
            Assertions.assertTrue(ordinary.exchangeTargets().stream()
                    .anyMatch(target -> target.filter.expr_order == -1));

            // The constant NULL arm of the union must reach the null-safe join.
            TranslatedPlan nullSafe = translate(String.format(sql, "<=>"));
            Assertions.assertTrue(nullSafe.exchangeTargets().stream()
                    .anyMatch(target -> target.filter.isNullAware()));
            Assertions.assertTrue(nullSafe.filters.getNereidsRuntimeFilter().stream()
                    .noneMatch(filter -> filter.getExprOrder() == -1));
        } finally {
            session.enableDecoupledRuntimeFilter = decoupled;
            session.minDecoupledRfTargetRows = minRows;
        }
    }

    @Test
    void testNotInOptionBindsExchangeInputBelowAggregate() {
        SessionVariable session = connectContext.getSessionVariable();
        int phase = session.aggPhase;
        boolean bucketed = session.enableBucketedHashAgg;
        int rule = ExpressionRuleType.IN_PREDICATE_EXTRACT_NON_CONSTANT.type();
        boolean disabled = session.getDisableNereidsExpressionRules().get(rule);
        try {
            session.aggPhase = 1;
            // Keep the shuffle below the one-phase aggregate.
            session.enableBucketedHashAgg = false;
            // Keep y inside NOT IN so the option is translated by visitNot.
            session.getDisableNereidsExpressionRules().set(rule);
            TranslatedPlan plan = translate("select y, g from (select y, g from"
                    + " (select lo_custkey + 1 as y, lo_partkey as g from lineorder) t group by y, g) u"
                    + " join [shuffle] customer on c_custkey = cast(2 not in (y, 5) as int)");
            ExchangeTarget lower = plan.exchangeTargets().stream()
                    .filter(target -> target.exchange.getChild(0) instanceof ScanNode)
                    .findFirst().orElseThrow();
            // The aggregate reuses y's ExprId but assigns it a different output slot.
            SlotDescriptor input = lower.exchange.getTupleIds().stream()
                    .flatMap(tuple -> plan.context.getTupleDesc(tuple).getSlots().stream())
                    .filter(slot -> "y".equals(slot.getLabel())).findFirst().orElseThrow();
            List<TExprNode> nodes = lower.filter.planId_to_target_expr.get(lower.exchange.getId().asInt()).nodes;
            Assertions.assertTrue(nodes.stream().anyMatch(node -> node.isSetInPredicate()
                    && node.in_predicate.is_not_in));
            TExprNode option = nodes.stream().filter(TExprNode::isSetSlotRef).findFirst().orElseThrow();
            Assertions.assertEquals(input.getId().asInt(), option.slot_ref.slot_id);
            plan.checkExchangeBindings();
        } finally {
            session.getDisableNereidsExpressionRules().set(rule, disabled);
            session.enableBucketedHashAgg = bucketed;
            session.aggPhase = phase;
        }
    }

    @Test
    void testComputedProbeAboveJoinRetainsExchangeAndScanTargets() {
        TranslatedPlan plan = translate("select x from (select lo_custkey + 1 as x from lineorder"
                + " join [broadcast] part on lo_partkey = p_partkey) t"
                + " join [shuffle] customer on x = c_custkey");
        Assertions.assertTrue(plan.exchangeTargets().stream()
                .anyMatch(target -> target.filter.getPlanIdToTargetExpr().size() > 1
                        && target.exchange.getChild(0) instanceof HashJoinNode));
        plan.checkExchangeBindings();
    }

    @Test
    void testProjectionOnExchangeBindsInputTuple() {
        TranslatedPlan plan = translate(SHUFFLE_JOIN, input -> (PhysicalPlan) input.rewriteDownShortCircuit(node -> {
            if (!(node instanceof PhysicalDistribute)) {
                return node;
            }
            PhysicalDistribute<?> distribute = (PhysicalDistribute<?>) node;
            return new PhysicalProject<>(ImmutableList.<NamedExpression>copyOf(distribute.getOutput()),
                    distribute.getLogicalProperties(), distribute)
                    .withPhysicalPropertiesAndStats(distribute.getPhysicalProperties(), distribute.getStats());
        }));
        Assertions.assertTrue(plan.exchangeTargets().stream()
                .anyMatch(target -> target.exchange.getOutputTupleDesc() != null));
        plan.checkExchangeBindings();
    }

    @Test
    void testMultipleExchangesReceiveSameFilter() {
        TranslatedPlan plan = translate(SHUFFLE_JOIN, input -> (PhysicalPlan) input.rewriteDownShortCircuit(node -> {
            if (!(node instanceof PhysicalDistribute)) {
                return node;
            }
            PhysicalDistribute<?> distribute = (PhysicalDistribute<?>) node;
            return new PhysicalDistribute<>(distribute.getDistributionSpec(), distribute)
                    .withPhysicalPropertiesAndStats(distribute.getPhysicalProperties(), distribute.getStats());
        }));
        Assertions.assertEquals(1, plan.filters.getLegacyFilters().size());
        Assertions.assertTrue(plan.exchangeTargets().size() >= 2);
        plan.checkExchangeBindings();
    }

    @Test
    void testGroupedUnionTargetsDeduplicateSharedExchange() {
        TranslatedPlan plan = translate("select u.k from (select lo_custkey as k from lineorder"
                + " union all select p_partkey as k from part) u"
                + " join [shuffle] customer on u.k = c_custkey");
        Assertions.assertEquals(2, plan.filters.getNereidsRuntimeFilter().size());
        Assertions.assertEquals(1, plan.filters.getLegacyFilters().size());
        Assertions.assertFalse(plan.exchangeTargets().isEmpty());
        for (ExchangeTarget target : plan.exchangeTargets()) {
            Assertions.assertEquals(1, target.exchange.treeToThrift().nodes.get(0).runtime_filters.size());
        }
        plan.checkExchangeBindings();
    }

    @Test
    void testExchangeAboveJoinKeepsCorrectProbeExpression() {
        TranslatedPlan plan = translate("select lo_custkey from lineorder"
                + " join [broadcast] part on lo_partkey = p_partkey"
                + " join [shuffle] customer on lo_custkey = c_custkey");
        Assertions.assertTrue(plan.exchangeTargets().stream()
                .anyMatch(target -> target.exchange.getChild(0).getChildren().size() > 1));
        plan.checkExchangeBindings();
    }

    @Test
    void testRecursiveTermKeepsOnlyScanTarget() {
        String sql = "with recursive walk as (select lo_custkey as k from lineorder"
                + " join [shuffle] customer on lo_custkey = c_custkey"
                + " union all select e.lo_custkey from lineorder e join [shuffle] walk w on e.lo_partkey = w.k"
                + " where w.k < 4) select k from walk";
        // The plan overload resets the CTE context after table collection, before binding the work table.
        PlanChecker checker = PlanChecker.from(connectContext).analyze(new NereidsParser().parseSingle(sql))
                .rewrite().optimize();
        PhysicalPlan physical = new PlanPostProcessors(checker.getCascadesContext()).process(checker.getBestPlanTree());
        TranslatedPlan plan = translate(checker, physical);
        PlanNode union = plan.nodes.values().stream().filter(RecursiveCteNode.class::isInstance)
                .findFirst().orElseThrow();
        List<PlanNode> recursiveNodes = new ArrayList<>();
        union.getChild(1).collectAll(node -> true, recursiveNodes);
        Assertions.assertTrue(recursiveNodes.stream().anyMatch(ExchangeNode.class::isInstance));
        List<ExchangeTarget> targets = plan.exchangeTargets();
        Assertions.assertFalse(targets.isEmpty(), "the anchor join should still filter at its receiver");
        Assertions.assertTrue(targets.stream().noneMatch(target -> recursiveNodes.contains(target.exchange)));
        PlanNode scan = recursiveNodes.stream().filter(ScanNode.class::isInstance).findFirst().orElseThrow();
        Assertions.assertTrue(plan.filters.getLegacyFilters().stream()
                .anyMatch(filter -> recursiveNodes.contains(filter.getBuilderNode())
                        && filter.toThrift().planId_to_target_expr.containsKey(scan.getId().asInt())));
        plan.checkExchangeBindings();
    }

    @Test
    void testOuterJoinExpansionBindsRightReceiverInput() {
        SessionVariable session = connectContext.getSessionVariable();
        boolean expand = session.expandRuntimeFilterByInnerJoin;
        try {
            session.expandRuntimeFilterByInnerJoin = true;
            TranslatedPlan plan = translate("select l.lo_orderdate, r.lo_partkey from lineorder l"
                    + " left join [shuffle] lineorder r on l.lo_orderdate = r.lo_partkey"
                    + " join [shuffle] customer on l.lo_orderdate = c_custkey");
            HashJoinNode outerJoin = plan.nodes.values().stream().filter(HashJoinNode.class::isInstance)
                    .map(HashJoinNode.class::cast).filter(join -> join.getJoinOp() == JoinOperator.LEFT_OUTER_JOIN)
                    .findFirst().orElseThrow();
            PlanNode receiver = outerJoin.getChild(1);
            ExchangeTarget right = plan.exchangeTargets().stream()
                    .filter(target -> target.exchange == receiver)
                    .filter(target -> "c_custkey".equals(target.filter.src_expr.nodes.get(0).label))
                    .findFirst().orElseThrow();
            SlotDescriptor input = receiver.getTupleIds().stream()
                    .flatMap(id -> plan.context.getTupleDesc(id).getSlots().stream())
                    .filter(slot -> "lo_partkey".equals(slot.getLabel())).findFirst().orElseThrow();
            List<TExprNode> expr = right.filter.planId_to_target_expr.get(right.exchange.getId().asInt()).nodes;
            Assertions.assertEquals(1, expr.size());
            Assertions.assertEquals(TExprNodeType.SLOT_REF, expr.get(0).node_type);
            Assertions.assertEquals(input.getId().asInt(), expr.get(0).slot_ref.slot_id);
            plan.checkExchangeBindings();
        } finally {
            session.expandRuntimeFilterByInnerJoin = expand;
        }
    }

    @Test
    void testEquivalentReceiverTargetsKeepFirstPredicate() {
        TranslatedPlan plan = translate(SHUFFLE_JOIN, UnaryOperator.identity(), filters -> {
            RuntimeFilter filter = filters.getNereidsRuntimeFilter().get(0);
            Map.Entry<Integer, Expression> target = filter.getExchangeTargets().entrySet().iterator().next();
            // Equivalence expansion may revisit one scan/receiver through another equality.
            // x and x + 0 are both valid targets; the protocol needs only one predicate per node.
            filter.addExchangeTargets(ImmutableMap.of(target.getKey(),
                    new Add(target.getValue(), new IntegerLiteral(0))));
            Assertions.assertSame(target.getValue(), filter.getExchangeTargets().get(target.getKey()));
        });
        Assertions.assertEquals(1, plan.exchangeTargets().size());
        plan.checkExchangeBindings();
    }

    @Test
    void testGroupedNonBlockingTargetKeepsZeroWait() {
        TranslatedPlan plan = translate("select u.k from (select lo_custkey as k from lineorder"
                + " union all select p_partkey as k from part) u"
                + " join [shuffle] customer on u.k = c_custkey", UnaryOperator.identity(),
                filters -> filters.getNereidsRuntimeFilter().get(0).setNonBlocking(true));
        Assertions.assertEquals(1, plan.filters.getLegacyFilters().size());
        Assertions.assertEquals(0, plan.filters.getLegacyFilters().get(0).toThrift().wait_time_ms);
        Assertions.assertFalse(plan.exchangeTargets().isEmpty());
        plan.checkExchangeBindings();
    }

    @Test
    void testCteSinkExpressionIsNotOverwrittenByReceiverTarget() {
        boolean oldMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        try {
            TranslatedPlan plan = translate("with t as (select lo_custkey as k from lineorder)"
                    + " select c1.k from t c1 join [shuffle] customer on c1.k = c_custkey"
                    + " union all select c2.k from t c2");
            Assertions.assertTrue(plan.filters.getNereidsRuntimeFilter().stream()
                    .anyMatch(filter -> filter.getTargetScan() instanceof PhysicalCTEConsumer));
            Assertions.assertFalse(plan.filters.getLegacyFilters().isEmpty());
            Assertions.assertTrue(plan.exchangeTargets().isEmpty());
        } finally {
            connectContext.getSessionVariable().enableCTEMaterialize = oldMaterialize;
        }
    }

    @Test
    void testPromotedCteFilterKeepsUnionReceiver() {
        SessionVariable session = connectContext.getSessionVariable();
        boolean materialize = session.enableCTEMaterialize;
        try {
            session.enableCTEMaterialize = true;
            // The constant arm requires a shuffle above the union. Both consumers use the same key.
            TranslatedPlan plan = translate("with t as (select lo_custkey as k from lineorder)"
                    + " select u.k from (select k from t union all select k from t union all select -1) u"
                    + " join [shuffle] customer on u.k = c_custkey");
            Assertions.assertEquals(1, plan.filters.getNereidsRuntimeFilter().size());
            Assertions.assertFalse(plan.filters.getNereidsRuntimeFilter().get(0).getTargetScan()
                    instanceof PhysicalCTEConsumer);
            // The two consumer exchanges are also eligible after their sink filters move to the
            // producer. They must not mask the absence of the distinct shuffle above the union.
            Assertions.assertEquals(2, plan.filters.getPlanNodeIdToCTEDataSinkMap().size());
            Assertions.assertEquals(1, plan.exchangeTargets().stream()
                    .filter(target -> target.exchange.getChild(0) instanceof UnionNode).count());
            plan.checkExchangeBindings();
        } finally {
            session.enableCTEMaterialize = materialize;
        }
    }

    @Test
    void testCteKeepsDistinctExchangeAboveAggregate() {
        SessionVariable session = connectContext.getSessionVariable();
        boolean materialize = session.enableCTEMaterialize;
        int phase = session.aggPhase;
        boolean useParentKey = session.aggShuffleUseParentKey;
        boolean prune = session.enableShuffleKeyPrune;
        try {
            session.enableCTEMaterialize = true;
            session.aggPhase = 1;
            session.aggShuffleUseParentKey = false;
            session.enableShuffleKeyPrune = false;
            TranslatedPlan plan = translate("with t as (select lo_custkey as k, lo_orderkey as g from lineorder)"
                    + " select a.k from (select k, g from t group by k, g) a"
                    + " join [shuffle] customer on a.k = c_custkey union all select k from t");
            Assertions.assertEquals(1, plan.exchangeTargets().size());
            ExchangeTarget upper = plan.exchangeTargets().get(0);
            Assertions.assertEquals(2, upper.filter.planId_to_target_expr.size());
            Assertions.assertTrue(plan.filters.getPlanNodeIdToCTEDataSinkMap().keySet().stream()
                    .anyMatch(id -> !id.equals(upper.exchange.getId())
                            && upper.filter.planId_to_target_expr.containsKey(id.asInt())));
            plan.checkExchangeBindings();
        } finally {
            session.enableCTEMaterialize = materialize;
            session.aggPhase = phase;
            session.aggShuffleUseParentKey = useParentKey;
            session.enableShuffleKeyPrune = prune;
        }
    }

    @Test
    void testGroupingSetsKeepExistingPushdownBarrier() {
        TranslatedPlan plan = translate("select t.k from (select lo_custkey as k from lineorder"
                + " group by grouping sets ((lo_custkey), ())) t"
                + " join [shuffle] customer on t.k = c_custkey");
        Assertions.assertTrue(plan.filters.getNereidsRuntimeFilter().isEmpty());
        Assertions.assertTrue(plan.exchangeTargets().isEmpty());
    }

    @Test
    void testTopNRemainsPushdownBarrier() {
        TranslatedPlan plan = translate("select t.k from (select lo_custkey as k from lineorder"
                + " order by lo_orderkey limit 10) t join [shuffle] customer on t.k = c_custkey");
        Assertions.assertTrue(plan.filters.getNereidsRuntimeFilter().isEmpty());
        Assertions.assertTrue(plan.exchangeTargets().isEmpty());
    }

    private TranslatedPlan translate(String sql) {
        return translate(sql, UnaryOperator.identity());
    }

    private TranslatedPlan translate(String sql, UnaryOperator<PhysicalPlan> beforeGeneration) {
        return translate(sql, beforeGeneration, filters -> { });
    }

    private TranslatedPlan translate(String sql, UnaryOperator<PhysicalPlan> beforeGeneration,
            Consumer<RuntimeFilterContext> beforeTranslation) {
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().optimize();
        PhysicalPlan physical = checker.getBestPlanTree();
        for (PlanPostProcessor processor : new PlanPostProcessors(checker.getCascadesContext()).getProcessors()) {
            if (processor instanceof RuntimeFilterGenerator) {
                // Inject legal physical shapes after normal project cleanup, before RF generation.
                physical = beforeGeneration.apply(physical);
            }
            physical = (PhysicalPlan) processor.processRoot(physical, checker.getCascadesContext());
        }
        beforeTranslation.accept(checker.getCascadesContext().getRuntimeFilterContext());
        return translate(checker, physical);
    }

    private TranslatedPlan translate(PlanChecker checker, PhysicalPlan physical) {
        PlanTranslatorContext context = new PlanTranslatorContext(checker.getCascadesContext());
        PlanFragment root = new PhysicalPlanTranslator(context).translatePlan(physical);
        return new TranslatedPlan(context, root, checker.getCascadesContext().getRuntimeFilterContext());
    }

    private static class ExchangeTarget {
        final ExchangeNode exchange;
        final TRuntimeFilterDesc filter;

        ExchangeTarget(ExchangeNode exchange, TRuntimeFilterDesc filter) {
            this.exchange = exchange;
            this.filter = filter;
        }
    }

    private static class TranslatedPlan {
        final PlanTranslatorContext context;
        final RuntimeFilterContext filters;
        final Map<Integer, PlanNode> nodes = new HashMap<>();

        TranslatedPlan(PlanTranslatorContext context, PlanFragment root, RuntimeFilterContext filters) {
            this.context = context;
            this.filters = filters;
            collectNodes(root.getPlanRoot());
        }

        void collectNodes(PlanNode node) {
            if (nodes.putIfAbsent(node.getId().asInt(), node) != null) {
                return;
            }
            node.getChildren().forEach(this::collectNodes);
        }

        List<ExchangeTarget> exchangeTargets() {
            List<ExchangeTarget> targets = new ArrayList<>();
            for (PlanNode node : nodes.values()) {
                if (!(node instanceof ExchangeNode)) {
                    continue;
                }
                List<TRuntimeFilterDesc> descs = node.treeToThrift().nodes.get(0).runtime_filters;
                if (descs != null) {
                    descs.forEach(desc -> targets.add(new ExchangeTarget((ExchangeNode) node, desc)));
                }
            }
            return targets;
        }

        void checkExchangeBindings() {
            for (ExchangeTarget target : exchangeTargets()) {
                Map<Integer, SlotDescriptor> inputSlots = target.exchange.getTupleIds().stream()
                        .flatMap(tuple -> context.getTupleDesc(tuple).getSlots().stream())
                        .collect(Collectors.toMap(slot -> slot.getId().asInt(), slot -> slot));
                List<TExprNode> nodes = target.filter.planId_to_target_expr.get(target.exchange.getId().asInt()).nodes;
                Assertions.assertTrue(nodes.stream().anyMatch(TExprNode::isSetSlotRef));
                for (TExprNode expr : nodes) {
                    if (expr.isSetSlotRef()) {
                        Assertions.assertTrue(inputSlots.containsKey(expr.slot_ref.slot_id),
                                "exchange RF must use an input slot, before receiver projection");
                    }
                }
                Assertions.assertTrue(target.exchange.getFragment().getTargetRuntimeFilterIds().stream()
                        .anyMatch(id -> id.asInt() == target.filter.filter_id));
            }
        }
    }
}
