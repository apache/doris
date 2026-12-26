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

package org.apache.doris.nereids.postprocess;

import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.datasets.ssb.SSBTestBase;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.processor.post.PlanPostProcessors;
import org.apache.doris.nereids.processor.post.TopnFilterContext;
import org.apache.doris.nereids.processor.post.TopnFilterPushDownVisitor;
import org.apache.doris.nereids.processor.post.TopnFilterPushDownVisitor.PushDownContext;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Substring;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.SortPhase;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterializeOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalNestedLoopJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRepeat;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTopN;
import org.apache.doris.nereids.trees.plans.physical.PhysicalUnion;
import org.apache.doris.nereids.trees.plans.physical.TopnFilter;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TSortAlgorithm;
import org.apache.doris.thrift.TSortNode;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TTopnFilterDesc;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class TopNRuntimeFilterTest extends SSBTestBase implements MemoPatternMatchSupported {
    private boolean previousEnableChangelog;

    @Override
    public void runBeforeAll() throws Exception {
        super.runBeforeAll();
        previousEnableChangelog = Config.enable_feature_changelog;
        Config.enable_feature_changelog = true;
        createTable("CREATE TABLE topn_safety (id INT, k INT, d DATE, ts BIGINT) DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
        createTable("CREATE TABLE topn_storage_agg (k INT, v BIGINT SUM) AGGREGATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        createTable("CREATE TABLE topn_storage_dup (k INT, v BIGINT) DUPLICATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        createTable("CREATE TABLE topn_storage_mor (k INT, v BIGINT) UNIQUE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1', "
                + "'enable_unique_key_merge_on_write'='false')");
        createTable("CREATE TABLE topn_storage_mow (k INT, v BIGINT) UNIQUE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1', "
                + "'enable_unique_key_merge_on_write'='true', 'changelog.enable'='true', "
                + "'changelog.need_historical_value'='true')");
        createTable("CREATE TABLE uuid_topn (id INT, u UUID) DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
        createTable("CREATE TABLE topn_nested_fields (id INT, "
                + "ts STRUCT<a: TIMESTAMPTZ(0), b: TIMESTAMPTZ(0)>, "
                + "si STRUCT<a: INT, b: INT>, sd STRUCT<a: DATE, b: DATE>) DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
    }

    @Override
    protected void runAfterAll() throws Exception {
        Config.enable_feature_changelog = previousEnableChangelog;
        super.runAfterAll();
    }

    @Test
    public void testTopNFilterPreservesStorageMergeTargets() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        String previousAlgorithm = connectContext.getSessionVariable().forceSortAlgorithm;
        String previousRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().forceSortAlgorithm = "heap";
        connectContext.getSessionVariable().setDisableNereidsRules(previousRules
                + ",PRUNE_EMPTY_PARTITION,PUSH_DOWN_TOP_N_THROUGH_UNION");
        try {
            for (String source : List.of("topn_storage_agg", "topn_storage_mor", "topn_storage_mow",
                    "topn_storage_mow@incr('incrementType'='MIN_DELTA')",
                    "topn_storage_mow@incr('incrementType'='DETAIL')")) {
                for (String key : List.of("k", "abs(k)")) {
                    for (String direction : List.of("ASC", "DESC")) {
                        String sql = "SELECT k,v FROM (SELECT k,v FROM " + source
                                + " UNION ALL SELECT k,v FROM topn_storage_dup) u ORDER BY "
                                + key + " " + direction + " NULLS LAST LIMIT 1";
                        PlanChecker checker = PlanChecker.from(connectContext).parse(sql);
                        // Direct analyzer tests must supply the planner's changelog reference timestamp.
                        checker.getCascadesContext().getStatementContext().getOrRegisterChangelogReferenceTso(
                                () -> TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis()));
                        checker.analyze().rewrite().implement();
                        PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                                .process(checker.getPhysicalPlan());
                        // Storage merges must retain ties even when there is no SQL aggregate node.
                        Assertions.assertFalse(plan.anyMatch(PhysicalHashAggregate.class::isInstance),
                                plan.treeString());
                        List<TopnFilter> filters = checker.getCascadesContext().getTopnFilterContext().getTopnFilters();
                        Assertions.assertEquals(1, filters.size(), plan.treeString());
                        TopnFilter filter = filters.get(0);
                        Assertions.assertEquals(2, filter.targets.size(), plan.treeString());
                        Assertions.assertTrue(filter.targets.keySet().stream().anyMatch(target ->
                                ((PhysicalOlapScan) target).getTable().getName().equals("topn_storage_dup")));
                        new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext()))
                                .translatePlan(plan);
                        TTopnFilterDesc desc = filter.toThrift();
                        Assertions.assertEquals(2, desc.getTargetNodeIdToTargetExprSize());
                        boolean strict = source.equals("topn_storage_mow") && key.equals("k");
                        Assertions.assertEquals(strict ? 2 : 0, desc.getStrictTargetNodeIdsSize(),
                                sql + "\n" + plan.treeString());
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().forceSortAlgorithm = previousAlgorithm;
            connectContext.getSessionVariable().setDisableNereidsRules(previousRules);
        }
    }

    @Test
    public void testTopNFilterRetainsSelectedIndexThroughLazyScan() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        String previousRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().setDisableNereidsRules(previousRules + ",PRUNE_EMPTY_PARTITION");
        try {
            PlanChecker checker = PlanChecker.from(connectContext)
                    .analyze("SELECT k,v FROM topn_storage_dup ORDER BY k LIMIT 1").rewrite().implement();
            PhysicalPlan plan = checker.getPhysicalPlan();
            PhysicalOlapScan scan = plan.<PhysicalOlapScan>collectToList(PhysicalOlapScan.class::isInstance).get(0);
            PhysicalTopN<?> topn = plan.<PhysicalTopN<?>>collectToList(node -> node instanceof PhysicalTopN
                    && ((PhysicalTopN<?>) node).getSortPhase() == SortPhase.LOCAL_SORT).get(0);
            OlapTable table = PlanConstructor.newOlapTable(10001, "topn_index_model", 0, KeysType.DUP_KEYS);
            table.setIndexMeta(10002, "aggregate_index", table.getFullSchema(), 0, 0, (short) 0,
                    TStorageType.COLUMN, KeysType.AGG_KEYS);
            for (long indexId : List.of(table.getBaseIndexId(), 10002L)) {
                PhysicalOlapScan selectedScan = Mockito.spy(scan);
                Mockito.doReturn(table).when(selectedScan).getTable();
                Mockito.doReturn(indexId).when(selectedScan).getSelectedIndexId();
                for (PhysicalOlapScan target : List.of(selectedScan, new PhysicalLazyMaterializeOlapScan(
                        selectedScan, Mockito.mock(SlotReference.class), List.of()))) {
                    TopnFilterContext context = new TopnFilterContext();
                    boolean accepted = new TopnFilterPushDownVisitor(context).pushDown(target,
                            new PushDownContext(topn, scan.getOutput().get(0), false));
                    Assertions.assertTrue(accepted);
                    Assertions.assertEquals(1, context.getTopnFilters().size());
                    Assertions.assertEquals(indexId == table.getBaseIndexId(),
                            context.getTopnFilters().get(0).isStrictEligible());
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().setDisableNereidsRules(previousRules);
        }
    }

    @Test
    public void testUseTopNRf() {
        String sql = "select * from customer order by c_custkey limit 5";
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        Plan rfSource = plan.child(0).child(0).child(0).child(0);
        Assertions.assertInstanceOf(PhysicalTopN.class, rfSource);
        PhysicalTopN<? extends Plan> localTopN
                = (PhysicalTopN<? extends Plan>) rfSource;
        Assertions.assertTrue(checker.getCascadesContext().getTopnFilterContext().isTopnFilterSource(localTopN));
        new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        TTopnFilterDesc desc = checker.getCascadesContext().getTopnFilterContext()
                .getTopnFilter(localTopN).toThrift();
        Assertions.assertFalse(desc.getTargetNodeIdToTargetExpr().isEmpty());
    }

    @Test
    public void testSerializedSortAlgorithmAndOrderKeys() {
        String previousAlgorithm = connectContext.getSessionVariable().forceSortAlgorithm;
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        try {
            for (String algorithm : List.of("heap", "topn", "full")) {
                connectContext.getSessionVariable().forceSortAlgorithm = algorithm;
                TSortAlgorithm expectedAlgorithm = algorithm.equals("heap") ? TSortAlgorithm.HEAP_SORT
                        : algorithm.equals("topn") ? TSortAlgorithm.TOPN_SORT : TSortAlgorithm.FULL_SORT;
                assertSerializedSortMetadata("SELECT id,k FROM topn_safety ORDER BY k LIMIT 3 OFFSET 2", expectedAlgorithm, 1);
                assertSerializedSortMetadata("SELECT id,k FROM topn_safety ORDER BY k,id LIMIT 3 OFFSET 2", expectedAlgorithm, 2);
                assertSerializedSortMetadata("SELECT id,k FROM topn_safety ORDER BY k,k LIMIT 3 OFFSET 2", expectedAlgorithm, 1);
                assertSerializedSortMetadata("SELECT id,k FROM topn_safety ORDER BY k,id,k LIMIT 3 OFFSET 2", expectedAlgorithm, 2);
            }
        } finally {
            connectContext.getSessionVariable().forceSortAlgorithm = previousAlgorithm;
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
        }
    }

    @Test
    public void testStrictBoundaryExplainAndMixedUnionPaths() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        String previousAlgorithm = connectContext.getSessionVariable().forceSortAlgorithm;
        boolean previousPushTopn = connectContext.getSessionVariable().pushTopnToAgg;
        String previousRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().forceSortAlgorithm = "heap";
        connectContext.getSessionVariable().pushTopnToAgg = false;
        connectContext.getSessionVariable().setDisableNereidsRules(previousRules
                + ",PRUNE_EMPTY_PARTITION,PUSH_DOWN_TOP_N_THROUGH_UNION");
        try {
            String scan = "SELECT k,ts AS v FROM topn_safety";
            String aggregate = "SELECT k,SUM(ts) AS v FROM topn_safety GROUP BY k HAVING SUM(ts)>0";
            String scalarAggregate = "SELECT CAST(1 AS INT) AS k,SUM(ts) AS v FROM topn_safety";
            Map<String, Boolean> queries = Map.of(
                    "SELECT k AS alias_key,ts FROM topn_safety WHERE ts=999 ORDER BY alias_key %s LIMIT 1 OFFSET 1", true,
                    "SELECT k,ts FROM topn_safety ORDER BY ABS(k) %s LIMIT 1", false,
                    "SELECT k,ts FROM topn_safety ORDER BY k %s,ts LIMIT 1", false,
                    "SELECT k,v FROM (" + scan + " UNION ALL " + scan + ") u ORDER BY k %s LIMIT 1", true,
                    "SELECT k,v FROM (" + scan + " UNION ALL " + aggregate + ") u ORDER BY k %s LIMIT 1", false,
                    "SELECT k,v FROM (" + aggregate + " UNION ALL " + scan + ") u ORDER BY k %s LIMIT 1", false,
                    "SELECT k,v FROM (" + scalarAggregate + " UNION ALL " + scan + ") u ORDER BY k %s LIMIT 1", true);
            for (Map.Entry<String, Boolean> query : queries.entrySet()) {
                for (String direction : List.of("ASC", "DESC")) {
                    PlanChecker.from(connectContext).checkPlannerResult(String.format(query.getKey(), direction),
                            planner -> {
                                String explain = planner.getFragments().stream()
                                        .map(fragment -> fragment.getExplainString(TExplainLevel.NORMAL))
                                        .collect(Collectors.joining("\n"));
                                Assertions.assertTrue(explain.contains("TOPN OPT:"), explain);
                                String boundary = direction.equals("ASC") ? "<" : ">";
                                boundary += query.getValue() ? "" : "=";
                                Assertions.assertTrue(explain.contains("TOPN filter boundary: " + boundary + "\n"),
                                        explain);
                                for (TopnFilter filter : planner.getTopnFilters()) {
                                    TTopnFilterDesc desc = filter.toThrift();
                                    Assertions.assertEquals(query.getValue() ? filter.legacyTargets.size() : 0,
                                            desc.getStrictTargetNodeIdsSize(), explain);
                                }
                            });
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().forceSortAlgorithm = previousAlgorithm;
            connectContext.getSessionVariable().pushTopnToAgg = previousPushTopn;
            connectContext.getSessionVariable().setDisableNereidsRules(previousRules);
        }
    }

    @Test
    public void testTopNFilterDoesNotRequireTotalSecondaryExpressions() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        try {
            for (String expression : List.of("weeks_add(d, 1)", "from_microsecond(ts)", "cast(ts AS TINYINT)")) {
                PlanChecker checker = PlanChecker.from(connectContext)
                        .analyze("SELECT k, " + expression + " AS v FROM topn_safety "
                                + "ORDER BY k, v LIMIT 3")
                        .rewrite().implement();
                PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                        .process(checker.getPhysicalPlan());
                Assertions.assertFalse(checker.getCascadesContext().getTopnFilterContext()
                        .getTopnFilters().isEmpty(), plan.treeString());
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
        }
    }

    @Test
    public void testTopNFilterStopsAtNonMovableSecondaryExpression() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        try {
            PlanChecker checker = PlanChecker.from(connectContext)
                    .analyze("SELECT k, assert_true(k < 3, 'out of range') AS v FROM topn_safety "
                            + "ORDER BY k, v LIMIT 3")
                    .rewrite().implement();
            PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                    .process(checker.getPhysicalPlan());
            Assertions.assertTrue(checker.getCascadesContext().getTopnFilterContext()
                    .getTopnFilters().isEmpty(), plan.treeString());
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
        }
    }

    @Test
    public void testTopNFilterCrossesAggregationOnGroupingKeys() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        boolean previousPushTopn = connectContext.getSessionVariable().pushTopnToAgg;
        boolean previousJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().pushTopnToAgg = false;
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        // Empty unit-test tables must retain scans to exercise the final translated plan.
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules + ",PRUNE_EMPTY_PARTITION");
        try {
            for (String sql : List.of(
                    "SELECT k, count(1) FROM topn_safety GROUP BY k ORDER BY k LIMIT 1",
                    "SELECT k, sum(ts + 1) FROM topn_safety GROUP BY k ORDER BY abs(k) LIMIT 1",
                    "SELECT k, count(DISTINCT ts) FROM topn_safety GROUP BY k ORDER BY k LIMIT 1",
                    "SELECT t.k, t.total FROM (SELECT k, count(1) AS total FROM topn_safety "
                            + "GROUP BY k HAVING total > 10) t JOIN customer c ON t.k = c.c_custkey "
                            + "ORDER BY t.k LIMIT 1",
                    "SELECT k, sum(ts) FROM topn_safety GROUP BY GROUPING SETS((k)) ORDER BY k LIMIT 2")) {
                // Inclusive target bounds retain all contributions at the boundary.
                PlanChecker.from(connectContext).checkPlannerResult(sql, planner -> {
                    String explain = planner.getFragments().stream()
                            .map(fragment -> fragment.getExplainString(TExplainLevel.NORMAL))
                            .collect(Collectors.joining("\n"));
                    Assertions.assertTrue(explain.contains("TOPN OPT:"), explain);
                    for (TopnFilter filter : planner.getTopnFilters()) {
                        Assertions.assertTrue(filter.toThrift().getStrictTargetNodeIds().isEmpty(), explain);
                    }
                });
            }
            assertTopNFilterPresence(
                    "SELECT k, sum(ts) AS s FROM topn_safety GROUP BY k ORDER BY s LIMIT 1", false);
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().pushTopnToAgg = previousPushTopn;
            connectContext.getSessionVariable().setDisableJoinReorder(previousJoinReorder);
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    @Test
    public void testTopNFilterThroughRepeat() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        boolean previousPushTopn = connectContext.getSessionVariable().pushTopnToAgg;
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().pushTopnToAgg = false;
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules
                + ",PRUNE_EMPTY_PARTITION,PUSH_DOWN_TOP_N_THROUGH_UNION");
        try {
            for (String groupingSets : List.of("((k), ())", "((k), (id))", "((k, id), (k))")) {
                for (String orderKey : List.of("k", "k + 1", "coalesce(k, 0)")) {
                    for (String direction : List.of("ASC", "DESC")) {
                        for (String nullOrder : List.of("FIRST", "LAST")) {
                            String sql = "SELECT k, c FROM (SELECT k, count(*) AS c FROM topn_safety "
                                    + "GROUP BY GROUPING SETS " + groupingSets
                                    + " UNION ALL SELECT c_custkey, CAST(0 AS BIGINT) FROM customer) u "
                                    + "ORDER BY " + orderKey + " " + direction + " NULLS " + nullOrder + " LIMIT 1";
                            PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
                            PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                                    .process(checker.getPhysicalPlan());
                            Assertions.assertTrue(plan.containsType(PhysicalRepeat.class), plan.treeString());
                            List<TopnFilter> filters = checker.getCascadesContext()
                                    .getTopnFilterContext().getTopnFilters();
                            Assertions.assertFalse(filters.isEmpty(), plan.treeString());
                            long targetCount = filters.stream().flatMap(filter -> filter.targets.keySet().stream())
                                    .distinct().count();
                            // Only the common grouping key keeps its value through every Repeat expansion.
                            Assertions.assertEquals(groupingSets.equals("((k, id), (k))") ? 2 : 1,
                                    targetCount, sql + "\n" + filters);
                        }
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().pushTopnToAgg = previousPushTopn;
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    @Test
    public void testTopNFilterDoesNotCrossAssertNumRows() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules
                + ",PRUNE_EMPTY_PARTITION,PUSH_DOWN_TOP_N_THROUGH_UNION");
        try {
            for (String direction : List.of("ASC", "DESC")) {
                for (boolean nullsFirst : List.of(true, false)) {
                    String sql = "SELECT k FROM (SELECT (SELECT k FROM topn_safety) AS k "
                            + "UNION ALL SELECT c_custkey FROM customer) u ORDER BY k " + direction
                            + " NULLS " + (nullsFirst ? "FIRST" : "LAST") + " LIMIT 1";
                    PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
                    PhysicalPlan plan = checker.getPhysicalPlan();
                    List<PhysicalAssertNumRows<? extends Plan>> assertions = plan.collectToList(
                            node -> node instanceof PhysicalAssertNumRows);
                    Assertions.assertEquals(1, assertions.size(), plan.treeString());
                    PhysicalAssertNumRows<? extends Plan> assertion = assertions.get(0);
                    List<PhysicalTopN<? extends Plan>> topns = plan.collectToList(node -> node instanceof PhysicalTopN);
                    Assertions.assertFalse(topns.isEmpty(), plan.treeString());
                    Slot slot = assertion.getOutput().get(0);
                    for (Expression probe : List.of(slot, new Coalesce(slot, new IntegerLiteral(-1)))) {
                        PushDownContext context = new PushDownContext(topns.get(0), probe, nullsFirst);
                        TopnFilterContext filters = new TopnFilterContext();
                        TopnFilterPushDownVisitor visitor = new TopnFilterPushDownVisitor(filters);
                        // Visit Assert directly so the test does not depend on the scalar join's probe side.
                        Assertions.assertFalse(visitor.pushDown(assertion, context), sql);
                        Assertions.assertTrue(filters.getTopnFilters().isEmpty(), sql);
                        // The child accepts this filter; Assert must protect its row count and empty-row behavior.
                        Assertions.assertTrue(visitor.pushDown(assertion.child(), context), sql);
                        Assertions.assertFalse(filters.getTopnFilters().isEmpty(), sql);
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    @Test
    public void testTopNFilterPreservesAggregateAndUnionTargets() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        String previousAlgorithm = connectContext.getSessionVariable().forceSortAlgorithm;
        boolean previousPushTopn = connectContext.getSessionVariable().pushTopnToAgg;
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().forceSortAlgorithm = "heap";
        connectContext.getSessionVariable().pushTopnToAgg = false;
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules
                + ",PRUNE_EMPTY_PARTITION,PUSH_DOWN_TOP_N_THROUGH_UNION");
        try {
            for (boolean grouped : List.of(false, true)) {
                for (String innerOrder : List.of("", " ORDER BY k LIMIT 2")) {
                    for (String order : List.of("ASC NULLS FIRST", "DESC NULLS FIRST",
                            "ASC NULLS LAST", "DESC NULLS LAST")) {
                        String sql = "SELECT k,s FROM (SELECT " + (grouped ? "k" : "CAST(1 AS INT)")
                                + " AS k, sum(ts + 1) AS s FROM (SELECT k,ts FROM topn_safety"
                                + innerOrder + ") a" + (grouped ? " GROUP BY k" : "")
                                + " UNION ALL SELECT k,ts AS s FROM topn_safety) u ORDER BY abs(k) "
                                + order + " LIMIT 1";
                        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
                        PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                                .process(checker.getPhysicalPlan());
                        List<PhysicalHashAggregate<?>> aggregates = plan.collectToList(
                                PhysicalHashAggregate.class::isInstance);
                        Assertions.assertFalse(aggregates.isEmpty(), plan.treeString());
                        List<PhysicalRelation> aggregateScans = aggregates.stream()
                                .flatMap(aggregate -> aggregate.<PhysicalRelation>collectToList(
                                        PhysicalRelation.class::isInstance).stream())
                                .distinct().collect(Collectors.toList());
                        Assertions.assertEquals(1, aggregateScans.size(), plan.treeString());
                        List<TopnFilter> filters = checker.getCascadesContext().getTopnFilterContext().getTopnFilters();
                        List<TopnFilter> outerFilters = filters.stream()
                                .filter(filter -> aggregates.stream().noneMatch(aggregate ->
                                        aggregate.anyMatch(node -> node == filter.topn)))
                                .collect(Collectors.toList());
                        Assertions.assertEquals(1, outerFilters.size(), plan.treeString());
                        // An inner TopN or scalar aggregate blocks the outer filter. Grouping-key
                        // pushdown remains inclusive when there is no intervening TopN.
                        boolean aggregateTarget = grouped && innerOrder.isEmpty();
                        int expectedTargets = aggregateTarget ? 2 : 1;
                        Assertions.assertEquals(expectedTargets, outerFilters.get(0).targets.size(), plan.treeString());
                        Assertions.assertEquals(aggregateTarget, outerFilters.get(0).targets.keySet().stream()
                                .anyMatch(aggregateScans::contains), plan.treeString());
                        // The independent TopN inside the aggregate can still filter its own scan.
                        long innerFilters = filters.stream()
                                .filter(filter -> aggregates.stream().anyMatch(aggregate ->
                                        aggregate.anyMatch(node -> node == filter.topn)))
                                .filter(filter -> filter.targets.keySet().stream().anyMatch(aggregateScans::contains))
                                .count();
                        Assertions.assertEquals(innerOrder.isEmpty() ? 0 : 1, innerFilters, plan.treeString());
                        new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext()))
                                .translatePlan(plan);
                        Assertions.assertEquals(expectedTargets, outerFilters.get(0).legacyTargets.size());
                        Assertions.assertFalse(outerFilters.get(0).toThrift().getTargetNodeIdToTargetExpr().isEmpty());
                        Assertions.assertTrue(outerFilters.get(0).toThrift().getStrictTargetNodeIds().isEmpty());
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().forceSortAlgorithm = previousAlgorithm;
            connectContext.getSessionVariable().pushTopnToAgg = previousPushTopn;
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    @Test
    public void testTopNFilterSupportsNestedOrderKeyWithSiblingPredicate() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        boolean previousPrune = connectContext.getSessionVariable().enablePruneNestedColumns;
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().enablePruneNestedColumns = true;
        // Empty unit-test tables must retain scans to exercise nested access-path translation.
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules + ",PRUNE_EMPTY_PARTITION");
        try {
            for (String column : List.of("ts", "si", "sd")) {
                for (String direction : List.of("ASC", "DESC")) {
                    String sql = "SELECT struct_element(" + column + ", 'a') FROM topn_nested_fields "
                            + "WHERE struct_element(" + column + ", 'b') IS NOT NULL "
                            + "ORDER BY 1 " + direction + " NULLS LAST LIMIT 1";
                    PlanChecker.from(connectContext).checkPlannerResult(sql, planner -> {
                        String explain = planner.getFragments().stream()
                                .map(fragment -> fragment.getExplainString(TExplainLevel.NORMAL))
                                .collect(Collectors.joining("\n"));
                        // TopN must retain its order field when the predicate reads only a sibling's nulls.
                        Assertions.assertTrue(explain.contains("TOPN OPT:"), explain);
                        Assertions.assertTrue(explain.contains("all access paths: ["
                                + column + ".a, " + column + ".b.NULL]"), explain);
                        Assertions.assertTrue(explain.contains("predicate access paths: ["
                                + column + ".b.NULL]"), explain);
                    });
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().enablePruneNestedColumns = previousPrune;
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    @Test
    public void testUuidTopNFilterPreservesOrderingAndNullPlacement() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        try {
            for (String direction : List.of("ASC", "DESC")) {
                for (String nullPlacement : List.of("FIRST", "LAST")) {
                    PlanChecker checker = PlanChecker.from(connectContext)
                            .analyze("SELECT id,u FROM uuid_topn ORDER BY u " + direction
                                    + " NULLS " + nullPlacement + ",id LIMIT 5")
                            .rewrite().implement();
                    new PlanPostProcessors(checker.getCascadesContext()).process(checker.getPhysicalPlan());
                    List<TopnFilter> filters = checker.getCascadesContext().getTopnFilterContext().getTopnFilters();
                    Assertions.assertFalse(filters.isEmpty());
                    for (TopnFilter filter : filters) {
                        Assertions.assertTrue(filter.topn.getOrderKeys().get(0).getExpr().getDataType().isUuidType());
                        Assertions.assertEquals(direction.equals("ASC"), filter.topn.getOrderKeys().get(0).isAsc());
                        Assertions.assertEquals(nullPlacement.equals("FIRST"),
                                filter.topn.getOrderKeys().get(0).isNullFirst());
                        Assertions.assertFalse(filter.targets.isEmpty());
                        Assertions.assertTrue(filter.targets.values().stream()
                                .allMatch(expr -> expr.getDataType().isUuidType()));
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
        }
    }

    @Test
    public void testTranslateTopNFilterTargetThroughLazyMaterializeOlapScan() {
        String sql = "select * from customer order by c_custkey limit 5";
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        new PlanPostProcessors(checker.getCascadesContext()).process(plan);

        TopnFilter filter = checker.getCascadesContext().getTopnFilterContext().getTopnFilters().stream()
                .filter(f -> f.targets.keySet().stream().anyMatch(PhysicalLazyMaterializeOlapScan.class::isInstance))
                .findFirst()
                .orElseThrow(() -> new AssertionError("topn filter target is not lazy materialize olap scan"));
        PhysicalLazyMaterializeOlapScan lazyScan = filter.targets.keySet().stream()
                .filter(PhysicalLazyMaterializeOlapScan.class::isInstance)
                .map(PhysicalLazyMaterializeOlapScan.class::cast)
                .findFirst()
                .orElseThrow(() -> new AssertionError("lazy materialize olap scan not found"));
        Expression probeExpr = filter.targets.get(lazyScan);

        TopnFilterContext topnFilterContext = new TopnFilterContext();
        topnFilterContext.addTopnFilter(filter.topn, lazyScan.getScan(), probeExpr, false);
        PlanTranslatorContext translatorContext = new PlanTranslatorContext();
        probeExpr.getInputSlots().forEach(slot -> translatorContext
                .createSlotDesc(translatorContext.generateTupleDesc(), (SlotReference) slot));
        ScanNode legacyScan = Mockito.mock(ScanNode.class);
        topnFilterContext.translateTarget(lazyScan, legacyScan, translatorContext);

        Assertions.assertTrue(topnFilterContext.getTopnFilter(filter.topn).legacyTargets.containsKey(legacyScan));
        topnFilterContext.addTopnFilter(filter.topn, lazyScan, probeExpr, true);
        topnFilterContext.translateTarget(lazyScan, legacyScan, translatorContext);
        Assertions.assertFalse(topnFilterContext.getTopnFilter(filter.topn).isStrictEligible());
        Assertions.assertEquals(1, topnFilterContext.getTopnFilter(filter.topn).legacyTargets.size());
    }

    @Test
    public void testUseTopNRfForComplexCase() {
        String sql = "select * from (select 1) tl join (select * from customer order by c_custkey limit 5) tb";
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        Plan rfSource = plan.child(0).child(1).child(0).child(0).child(0);
        Assertions.assertEquals(SortPhase.LOCAL_SORT, ((PhysicalTopN<? extends Plan>) rfSource).getSortPhase());
        PhysicalTopN<? extends Plan> localTopN = (PhysicalTopN<? extends Plan>) rfSource;
        Assertions.assertTrue(checker.getCascadesContext().getTopnFilterContext().isTopnFilterSource(localTopN));
    }

    @Test
    public void testNotUseTopNRfOnWindow() {
        String sql = "select rank() over (partition by c_nation order by c_custkey) "
                + "from customer order by c_custkey limit 3";
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql)
                .rewrite().implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        System.out.println(plan.treeString());
        PhysicalTopN<? extends Plan> localTopN =
                (PhysicalTopN<? extends Plan>) plan.child(0).child(0).child(0);
        Assertions.assertTrue(localTopN.getSortPhase().isLocal());
        Assertions.assertFalse(checker.getCascadesContext().getTopnFilterContext().isTopnFilterSource(localTopN));
    }

    @Test
    public void testNotUseTopNRfForUnsupportedComplexOrderKey() {
        String sql = "select c_custkey from customer order by array(c_custkey) limit 5";
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);

        List<PhysicalTopN<? extends Plan>> localTopNs = plan.collectToList(
                node -> node instanceof PhysicalTopN
                        && ((PhysicalTopN<?>) node).getSortPhase().isLocal());
        Assertions.assertFalse(localTopNs.isEmpty(), plan.treeString());
        for (PhysicalTopN<? extends Plan> localTopN : localTopNs) {
            Assertions.assertFalse(
                    checker.getCascadesContext().getTopnFilterContext().isTopnFilterSource(localTopN));
        }
    }

    @Test
    public void testTopNFilterRejectsNullToNonNullThroughOuterJoin() {
        checkTopNFilterThroughJoin(List.of(
                "coalesce(l.k, -1)",
                "ifnull(l.k, -1)",
                "if(l.k is null, -1, l.k)",
                "case when l.k is null then -1 else l.k end",
                "coalesce(l.k, -1) - 1",
                "cast(l.k is null as int)",
                "cast(l.k <=> 0 as int)",
                "cast(to_json(array(l.k)) as string)",
                "to_uuid_or_default(cast(l.k as string))",
                "to_uuid_or_default(cast(l.k as string), cast('00000000000000000000000000000001' as uuid))"),
                List.of("RIGHT OUTER", "FULL OUTER"), false, false);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "array_position([0, 1], l.k)",
        "make_set(1, cast(l.k as string))",
        "array_contains([1], l.k)",
        "countequal([1], l.k)",
        "cardinality(array_remove([1], l.k))",
        "cardinality(array_pushback([1], l.k))",
        "cardinality(array_pushfront([1], l.k))",
        "cardinality(array_sortby([1], split_by_string(cast(l.k as string), ',')))",
        "map_contains_key(map(1, 1), l.k)",
        "map_contains_value(map(1, 1), l.k)",
        "map_contains_entry(map(1, 1), 1, l.k)",
        "element_at(map(cast(null as int), 0, 1, 1), l.k)",
        "char(l.k)",
        "elt(1, 'a', cast(l.k as string))",
        "nullif(1, l.k)",
        "cast(json_insert('{}', '$.a', l.k) as string)",
        "cast(json_replace('{\"a\":0}', '$.a', l.k) as string)",
        "cast(json_set('{}', '$.a', l.k) as string)",
        "cast(json_parse_error_to_value('{}', to_json(l.k)) as string)",
        "bitmap_to_string(bitmap_or(to_bitmap(1), bitmap_from_string(cast(l.k as string))))"
    })
    public void testTopNFilterRejectsBuiltinsThatConsumeNullThroughOuterJoin(String expression) {
        checkTopNFilterThroughJoin(List.of(expression), List.of("RIGHT OUTER", "FULL OUTER"), false, false);
    }

    @Test
    public void testTopNFilterRejectsScalarUdfThroughNullGeneratingSide() throws Exception {
        createFunction("CREATE FUNCTION topn_nonnullable_udf(INT) RETURNS INT PROPERTIES ("
                + "'type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2', "
                + "'volatility'='immutable', 'always_nullable'='false')");
        createFunction("CREATE FUNCTION topn_nullable_udf(INT) RETURNS INT PROPERTIES ("
                + "'type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2', "
                + "'volatility'='immutable', 'always_nullable'='true')");
        List<String> expressions = List.of("topn_nonnullable_udf(l.k)", "topn_nullable_udf(l.k)");
        checkTopNFilterThroughJoin(expressions, List.of("RIGHT OUTER", "FULL OUTER"), false, false);
        checkTopNFilterThroughJoin(expressions, List.of("INNER", "LEFT OUTER"), false, true);
    }

    @Test
    public void testTopNFilterPreservesNullPropagatingOuterJoinExpressions() {
        checkTopNFilterThroughJoin(List.of("l.k", "cast(l.k as bigint)", "abs(l.k)",
                "element_at([1, 2], l.k + 1)", "to_uuid_or_zero(cast(l.k as string))"),
                List.of("RIGHT OUTER", "FULL OUTER"), false, true);
        checkTopNFilterThroughJoin(List.of("l.k"), List.of("RIGHT OUTER", "FULL OUTER"), true, false);
    }

    @Test
    public void testTopNFilterPreservesNonNullGeneratingJoinSide() {
        checkTopNFilterThroughJoin(List.of("coalesce(l.k, -1)", "to_uuid_or_default(cast(l.k as string))",
                "array_position([0, 1], l.k)", "make_set(1, cast(l.k as string))",
                "map_contains_value(map(1, 1), l.k)"), List.of("INNER", "LEFT OUTER"), false, true);
    }

    private void checkTopNFilterThroughJoin(List<String> expressions, List<String> joinTypes,
            boolean nullsFirst, boolean expectedFilter) {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        boolean previousJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules + ",PRUNE_EMPTY_PARTITION");
        try {
            for (String joinType : joinTypes) {
                for (boolean hashJoin : List.of(true, false)) {
                    String condition = hashJoin ? "l.id = r.id" : "l.id < r.id";
                    for (String expression : expressions) {
                        String sql = "SELECT " + expression + " AS sort_key FROM topn_safety l "
                                + joinType + " JOIN topn_safety r ON " + condition
                                + " ORDER BY sort_key NULLS " + (nullsFirst ? "FIRST" : "LAST") + " LIMIT 1";
                        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
                        PhysicalPlan plan = checker.getPhysicalPlan();
                        Assertions.assertTrue(plan.anyMatch(node -> hashJoin
                                ? node instanceof PhysicalHashJoin : node instanceof PhysicalNestedLoopJoin),
                                sql + "\n" + plan.treeString());
                        // Exercise the visitor even when the planner chooses a single-stage sort.
                        List<PhysicalTopN<? extends Plan>> topns = plan.collectToList(
                                node -> node instanceof PhysicalTopN);
                        Assertions.assertFalse(topns.isEmpty(), plan.treeString());
                        TopnFilterContext filters = new TopnFilterContext();
                        TopnFilterPushDownVisitor visitor = new TopnFilterPushDownVisitor(filters);
                        for (PhysicalTopN<? extends Plan> topn : topns) {
                            topn.accept(visitor, new PushDownContext(topn, topn.getOrderKeys().get(0).getExpr(),
                                    topn.getOrderKeys().get(0).isNullFirst()));
                        }
                        Assertions.assertEquals(expectedFilter, !filters.getTopnFilters().isEmpty(),
                                sql + "\n" + plan.treeString());
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().setDisableJoinReorder(previousJoinReorder);
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    @Test
    public void testProbeExprNullableThroughRightOuterJoin() {
        // topn node push down filter value to scan node.
        // the filter value is nullable.
        // but c_name in scan node is not nullable. so we use
        // substring(nullable(c_name), 1, 5) as probe expr on scan node
        String sql = "select substring(c_name, 1, 5) "
                + "from customer c right outer join lineorder l "
                + "on c.c_custkey = l.lo_custkey "
                + "order by substring(c_name, 1, 5) nulls last limit 3";
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);

        TopnFilterContext ctx = checker.getCascadesContext().getTopnFilterContext();
        Assertions.assertFalse(ctx.getTopnFilters().isEmpty(), "topn filter should be created");

        TopnFilter filter = ctx.getTopnFilters().stream()
                .filter(f -> f.targets.values().stream().anyMatch(expr -> expr instanceof Substring))
                .findFirst()
                .orElseThrow(() -> new AssertionError("topn filter with substring probe not found"));

        Map.Entry<PhysicalRelation, Expression> target = filter.targets.entrySet().stream()
                .filter(entry -> entry.getValue() instanceof Substring)
                .findFirst()
                .orElseThrow(() -> new AssertionError("substring probe target not found"));
        PhysicalRelation relation = target.getKey();
        Expression probeExpr = target.getValue();

        Slot cNameSlot = relation.getOutput().stream()
                .filter(slot -> slot.getName().equalsIgnoreCase("c_name"))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("c_name slot not found"));

        Expression expectedProbeExpr = new Substring(new Nullable(cNameSlot), new IntegerLiteral(1),
                new IntegerLiteral(5));
        Assertions.assertEquals(expectedProbeExpr, probeExpr);
    }

    private void assertSerializedSortMetadata(String sql, TSortAlgorithm expectedAlgorithm, int expectedKeyCount) {
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
        PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                .process(checker.getPhysicalPlan());
        TopnFilterContext context = checker.getCascadesContext().getTopnFilterContext();
        Assertions.assertFalse(context.getTopnFilters().isEmpty(), plan.treeString());
        new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        for (TopnFilter filter : context.getTopnFilters()) {
            TSortNode sort = filter.legacySortNode.treeToThrift().getNodes().get(0).getSortNode();
            Assertions.assertTrue(sort.isSetAlgorithm());
            Assertions.assertEquals(expectedAlgorithm, sort.getAlgorithm(), plan.treeString());
            Assertions.assertEquals(expectedKeyCount, sort.getSortInfo().getOrderingExprsSize());
            // The local heap must retain the final LIMIT + OFFSET candidates (3 + 2).
            Assertions.assertEquals(5L, filter.legacySortNode.getLimit() + filter.legacySortNode.getOffset());
            TTopnFilterDesc desc = filter.toThrift();
            Assertions.assertTrue(desc.isSetStrictTargetNodeIds());
            boolean strict = expectedAlgorithm == TSortAlgorithm.HEAP_SORT && expectedKeyCount == 1;
            Assertions.assertTrue(filter.legacySortNode.getNodeExplainString("", TExplainLevel.NORMAL)
                    .contains("TOPN filter boundary: " + (strict ? "<\n" : "<=\n")));
            Assertions.assertEquals(expectedAlgorithm == TSortAlgorithm.HEAP_SORT && expectedKeyCount == 1
                    ? desc.getTargetNodeIdToTargetExprSize() : 0, desc.getStrictTargetNodeIdsSize());
        }
    }

    @Test
    public void testTopNFilterPreservesRightJoinRows() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        String previousAlgorithm = connectContext.getSessionVariable().forceSortAlgorithm;
        boolean previousJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().forceSortAlgorithm = "heap";
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules
                + ",PRUNE_EMPTY_PARTITION,PUSH_DOWN_TOP_N_THROUGH_UNION,PUSH_DOWN_TOP_N_THROUGH_JOIN");
        try {
            for (JoinType joinType : List.of(JoinType.RIGHT_OUTER_JOIN, JoinType.FULL_OUTER_JOIN,
                    JoinType.RIGHT_ANTI_JOIN, JoinType.RIGHT_SEMI_JOIN, JoinType.INNER_JOIN,
                    JoinType.LEFT_OUTER_JOIN)) {
                String joinSql = joinType.name().replace('_', ' ');
                String payload = joinType.isRightAntiJoin() || joinType.isRightSemiJoin() ? "b.ts" : "a.ts";
                for (String condition : List.of("=", "<")) {
                    for (String rank : List.of("b.k", "CAST(1 AS INT)", "CAST(sleep(0) AS INT)")) {
                        for (String order : List.of("ASC NULLS FIRST", "DESC NULLS FIRST",
                                "ASC NULLS LAST", "DESC NULLS LAST")) {
                            String sql = "SELECT k,payload FROM (SELECT /*+ leading(a b) */ " + rank
                                    + " AS k," + payload + " AS payload FROM topn_safety a " + joinSql
                                    + " topn_safety b ON a.k " + condition + " b.k UNION ALL "
                                    + "SELECT k,ts AS payload FROM topn_safety) u ORDER BY k " + order + " LIMIT 1";
                            PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
                            PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                                    .process(checker.getPhysicalPlan());
                            AbstractPhysicalJoin<?, ?> join = getOnlyJoin(plan);
                            Assertions.assertEquals(joinType, join.getJoinType(), plan.treeString());
                            Assertions.assertEquals(condition.equals("="), join instanceof PhysicalHashJoin,
                                    plan.treeString());
                            boolean safeJoin = joinType.isInnerJoin() || joinType.isLeftOuterJoin()
                                    || joinType.isRightSemiJoin();
                            boolean safeNullOrder = !joinType.isLeftOuterJoin() || order.contains("LAST");
                            boolean canResolveProbe = condition.equals("=") || rank.startsWith("CAST");
                            assertSubtreeTopNTargets(checker, plan, join, safeJoin && safeNullOrder && canResolveProbe);
                        }
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().forceSortAlgorithm = previousAlgorithm;
            connectContext.getSessionVariable().setDisableJoinReorder(previousJoinReorder);
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    @Test
    public void testTopNFilterPreservesRightSemiMark() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        String previousAlgorithm = connectContext.getSessionVariable().forceSortAlgorithm;
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().forceSortAlgorithm = "heap";
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules
                + ",PRUNE_EMPTY_PARTITION,PUSH_DOWN_TOP_N_THROUGH_UNION,PUSH_DOWN_TOP_N_THROUGH_JOIN");
        try {
            for (String order : List.of("ASC NULLS FIRST", "DESC NULLS FIRST",
                    "ASC NULLS LAST", "DESC NULLS LAST")) {
                String sql = "SELECT k,m FROM (SELECT CAST(1 AS INT) AS k, "
                        + "EXISTS(SELECT 1 FROM topn_safety a WHERE a.k = b.k) AS m FROM topn_safety b "
                        + "UNION ALL SELECT k,k IS NOT NULL AS m FROM topn_safety) u ORDER BY k " + order + " LIMIT 1";
                PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
                // JoinCommute permits this hash mark alternative. Exercise it independently of costing.
                PhysicalPlan plan = (PhysicalPlan) checker.getPhysicalPlan().rewriteUp(node -> {
                    if (node instanceof PhysicalHashJoin && ((PhysicalHashJoin<?, ?>) node).isMarkJoin()) {
                        PhysicalHashJoin<?, ?> join = (PhysicalHashJoin<?, ?>) node;
                        Assertions.assertFalse(join.getHashJoinConjuncts().isEmpty());
                        Assertions.assertTrue(join.getMarkJoinConjuncts().isEmpty());
                        if (join.getJoinType().isLeftSemiJoin()) {
                            PhysicalHashJoin<Plan, Plan> swapped = new PhysicalHashJoin<>(JoinType.RIGHT_SEMI_JOIN,
                                    join.getHashJoinConjuncts(), join.getOtherJoinConjuncts(),
                                    join.getMarkJoinConjuncts(), join.getDistributeHint(),
                                    join.getMarkJoinSlotReference(), join.getLogicalProperties(),
                                    join.right(), join.left());
                            swapped = swapped.withPhysicalPropertiesAndStats(join.getPhysicalProperties(), join.getStats());
                            swapped.addFilterConjuncts(join.getFilterConjuncts());
                            swapped.setShouldTranslateOutput(join.isShouldTranslateOutput());
                            return swapped;
                        }
                    }
                    return node;
                });
                plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
                AbstractPhysicalJoin<?, ?> join = getOnlyJoin(plan);
                Assertions.assertEquals(JoinType.RIGHT_SEMI_JOIN, join.getJoinType(), plan.treeString());
                Assertions.assertTrue(join.isMarkJoin(), plan.treeString());
                assertSubtreeTopNTargets(checker, plan, join, false);
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().forceSortAlgorithm = previousAlgorithm;
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    @Test
    public void testTopNFilterDoesNotReevaluateVolatileProbe() {
        double previousRatio = connectContext.getSessionVariable().topnFilterRatio;
        String previousAlgorithm = connectContext.getSessionVariable().forceSortAlgorithm;
        String previousDisabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().topnFilterRatio = 1000000;
        connectContext.getSessionVariable().forceSortAlgorithm = "heap";
        connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules
                + ",PRUNE_EMPTY_PARTITION,PUSH_DOWN_TOP_N_THROUGH_UNION");
        try {
            Map<String, Boolean> ranks = Map.of(
                    "if(rand(3) < 0.5, 0, 1)", false,
                    "if(rand(3) < 0.5, 0, 1) + k", false,
                    "cast(if(rand(3) < 0.5, 0, 1) + k AS BIGINT)", false,
                    "length(uuid())", false,
                    "abs(k)", true,
                    "CAST(1 AS INT)", true);
            for (Map.Entry<String, Boolean> rank : ranks.entrySet()) {
                for (String order : List.of("ASC NULLS FIRST", "DESC NULLS FIRST",
                        "ASC NULLS LAST", "DESC NULLS LAST")) {
                    String sql = "SELECT k,payload FROM (SELECT " + rank.getKey()
                            + " AS k,ts AS payload FROM topn_safety UNION ALL "
                            + "SELECT k,ts AS payload FROM topn_safety) u ORDER BY k " + order + " LIMIT 1";
                    PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
                    PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                            .process(checker.getPhysicalPlan());
                    List<PhysicalUnion> unions = plan.collectToList(PhysicalUnion.class::isInstance);
                    Assertions.assertEquals(1, unions.size(), plan.treeString());
                    Plan branch = unions.get(0).child(0);
                    Assertions.assertEquals(1, branch.collectToList(PhysicalRelation.class::isInstance).size());
                    Assertions.assertEquals(!rank.getValue(), branch.anyMatch(node -> ((Plan) node).getExpressions()
                            .stream().anyMatch(Expression::containsVolatileExpression)), plan.treeString());
                    // Alias expansion must reject the volatile branch while retaining the deterministic sibling.
                    assertSubtreeTopNTargets(checker, plan, branch, rank.getValue());
                    if (!rank.getValue()) {
                        // Without a sibling, the source must not register any scan filter at all.
                        assertTopNFilterPresence("SELECT " + rank.getKey() + " AS rk,ts FROM topn_safety "
                                + "ORDER BY rk " + order + " LIMIT 1", false);
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().topnFilterRatio = previousRatio;
            connectContext.getSessionVariable().forceSortAlgorithm = previousAlgorithm;
            connectContext.getSessionVariable().setDisableNereidsRules(previousDisabledRules);
        }
    }

    private AbstractPhysicalJoin<?, ?> getOnlyJoin(PhysicalPlan plan) {
        List<AbstractPhysicalJoin<?, ?>> joins = plan.collectToList(AbstractPhysicalJoin.class::isInstance);
        Assertions.assertEquals(1, joins.size(), plan.treeString());
        return joins.get(0);
    }

    private void assertSubtreeTopNTargets(PlanChecker checker, PhysicalPlan plan, Plan subtree,
            boolean allowSubtreeTarget) {
        List<TopnFilter> filters = checker.getCascadesContext().getTopnFilterContext().getTopnFilters();
        List<TopnFilter> outerFilters = filters.stream()
                .filter(filter -> !subtree.anyMatch(node -> node == filter.topn)).collect(Collectors.toList());
        Assertions.assertEquals(1, outerFilters.size(), plan.treeString());
        TopnFilter filter = outerFilters.get(0);
        List<PhysicalRelation> subtreeScans = subtree.collectToList(PhysicalRelation.class::isInstance);
        // The safe UNION sibling still supplies a bound; check the other branch independently.
        Assertions.assertEquals(allowSubtreeTarget ? 2 : 1, filter.targets.size(), plan.treeString());
        Assertions.assertEquals(allowSubtreeTarget,
                filter.targets.keySet().stream().anyMatch(subtreeScans::contains), plan.treeString());
        new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        Assertions.assertEquals(allowSubtreeTarget ? 2 : 1, filter.legacyTargets.size());
        Assertions.assertEquals(allowSubtreeTarget ? 2 : 1,
                filter.toThrift().getTargetNodeIdToTargetExprSize());
    }

    private void assertTopNFilterPresence(String sql, boolean expected) {
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
        PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                .process(checker.getPhysicalPlan());
        Assertions.assertEquals(expected,
                !checker.getCascadesContext().getTopnFilterContext().getTopnFilters().isEmpty(),
                plan.treeString());
        if (expected) {
            new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
            for (TopnFilter filter : checker.getCascadesContext().getTopnFilterContext().getTopnFilters()) {
                TTopnFilterDesc desc = filter.toThrift();
                Assertions.assertEquals(filter.legacyTargets.size(), desc.getTargetNodeIdToTargetExprSize());
            }
        }
    }
}
