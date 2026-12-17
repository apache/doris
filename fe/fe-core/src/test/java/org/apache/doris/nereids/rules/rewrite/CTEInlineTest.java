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

import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.MatchAll;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

public class CTEInlineTest extends TestWithFeService implements MemoPatternMatchSupported {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        connectContext.setDatabase("test");
        createTable("CREATE TABLE cte_inline_tbl (\n"
                + "  id int NULL,\n"
                + "  val int NULL\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\"replication_num\" = \"1\")");
        createTable("CREATE TABLE cte_inline_text (\n"
                + "  id int NULL,\n"
                + "  c1 text NULL,\n"
                + "  v variant NULL,\n"
                + "  INDEX idx_c1 (c1) USING INVERTED PROPERTIES (\"parser\" = \"english\")\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\"replication_num\" = \"1\", \"inverted_index_storage_format\" = \"V3\")");
        createTable("CREATE TABLE cte_inline_varchar (\n"
                + "  id int NULL,\n"
                + "  msg varchar(100) NULL,\n"
                + "  INDEX idx_msg (msg) USING INVERTED PROPERTIES (\"parser\" = \"english\")\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\"replication_num\" = \"1\")");
        createTable("CREATE TABLE cte_inline_array (id INT, tags ARRAY<STRING>, INDEX idx_tags(tags) USING INVERTED) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES (\"replication_num\" = \"1\")");
        createTable("CREATE TABLE cte_inline_unindexed (id INT, msg VARCHAR(100) NOT NULL) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES (\"replication_num\" = \"1\")");
        createTable("CREATE TABLE cte_inline_ann (\n"
                + "  id int NOT NULL,\n"
                + "  embedding array<float> NOT NULL,\n"
                + "  INDEX idx_ann (embedding) USING ANN PROPERTIES (\n"
                + "    \"index_type\" = \"hnsw\", \"metric_type\" = \"l2_distance\", \"dim\" = \"2\")\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\"replication_num\" = \"1\")");
    }

    @Test
    public void recCteInline() {
        String sql = new StringBuilder().append("with recursive t1 as (\n").append("    select\n")
                .append("        1 as c1,\n").append("        1 as c2\n").append("),\n").append("t2 as (\n")
                .append("    select\n").append("        2 as c1,\n").append("        2 as c2\n").append("),\n")
                .append("t3 as (\n").append("    select\n").append("        3 as c1,\n").append("        3 as c2\n")
                .append("),\n").append("xx as (\n").append("    select\n").append("        c1,\n")
                .append("        c2\n").append("    from\n").append("        t1\n").append("    union\n")
                .append("    select\n").append("        t2.c1,\n").append("        t2.c2\n").append("    from\n")
                .append("        t2,\n").append("        xx\n").append("    where\n").append("        t2.c1 = xx.c1\n")
                .append("),\n").append("yy as (\n").append("    select\n").append("        c1,\n")
                .append("        c2\n").append("    from\n").append("        t3\n").append("    union\n")
                .append("    select\n").append("        t3.c1,\n").append("        t3.c2\n").append("    from\n")
                .append("        t3,\n").append("        yy,\n").append("        xx\n").append("    where\n")
                .append("        t3.c1 = yy.c1\n").append("        and t3.c2 = xx.c1\n").append(")\n")
                .append("select\n").append("    *\n").append("from\n").append("    yy y1,\n").append("    yy y2;")
                .toString();
        LogicalPlan unboundPlan = new NereidsParser().parseSingle(sql);
        StatementContext statementContext = new StatementContext(connectContext,
                new OriginStatement(sql, 0));
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        planner.planWithLock(unboundPlan, PhysicalProperties.ANY,
                ExplainCommand.ExplainLevel.REWRITTEN_PLAN);
        MemoTestUtils.initMemoAndValidState(planner.getCascadesContext());
        PlanChecker.from(planner.getCascadesContext()).matches(
                this.logicalRecursiveUnion(
                        any(
                        ),
                        logicalRecursiveUnionProducer(
                                logicalProject(
                                        logicalJoin(
                                                any(),
                                                logicalProject(
                                                        logicalFilter(
                                                                logicalRecursiveUnion().when(cte -> cte.getCteName().equals("xx"))
                                                        )
                                                )
                                        )
                                )
                        )
                ).when(cte -> cte.getCteName().equals("yy"))
        );
    }

    @Test
    public void inlineTransitiveRecursiveDependencies() {
        boolean oldEnableCteMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        int oldCteInlineMode = connectContext.getSessionVariable().cteInlineMode;
        int oldInlineCteReferencedThreshold = connectContext.getSessionVariable().inlineCTEReferencedThreshold;
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        connectContext.getSessionVariable().cteInlineMode = 0;
        connectContext.getSessionVariable().inlineCTEReferencedThreshold = 1;
        try {
            for (String input : new String[] {"base", "middle"}) {
                String sql = "with recursive "
                        + "base as (select 1 as src, 2 as dst union all select 2, 3), "
                        + "middle as (select * from base union all select * from base), "
                        + "edges as (select * from " + input + " union all select * from " + input + "), "
                        + "ordinary as (select id from cte_inline_tbl), "
                        + "r1(n) as (select 1 union all "
                        + "select e.dst from r1 r join edges e on r.n = e.src), "
                        + "r2(n) as (select 2 union all "
                        + "select e.dst from r2 r join edges e on r.n = e.src) "
                        + "select r1.n, r2.n from r1 join r2 on r1.n = r2.n "
                        + "join ordinary a on a.id = r1.n join ordinary b on b.id = r2.n";
                LogicalPlan unboundPlan = new NereidsParser().parseSingle(sql);
                NereidsPlanner planner = new NereidsPlanner(new StatementContext(connectContext,
                        new OriginStatement(sql, 0)));
                planner.planWithLock(unboundPlan, PhysicalProperties.ANY,
                        ExplainCommand.ExplainLevel.REWRITTEN_PLAN);
                List<LogicalCTEConsumer> consumers = planner.getRewrittenPlan()
                        .collectToList(p -> p instanceof LogicalCTEConsumer);
                Assertions.assertEquals(2, consumers.size());
                Assertions.assertTrue(consumers.stream().allMatch(c -> c.getName().equals("ordinary")));
            }
        } finally {
            connectContext.getSessionVariable().enableCTEMaterialize = oldEnableCteMaterialize;
            connectContext.getSessionVariable().cteInlineMode = oldCteInlineMode;
            connectContext.getSessionVariable().inlineCTEReferencedThreshold = oldInlineCteReferencedThreshold;
        }
    }

    @Test
    public void refreshCteConsumersAfterNormalizeEliminatesEmptyBranch() {
        int oldCteInlineMode = connectContext.getSessionVariable().cteInlineMode;
        int oldInlineCteReferencedThreshold = connectContext.getSessionVariable().inlineCTEReferencedThreshold;
        connectContext.getSessionVariable().cteInlineMode = 0;
        connectContext.getSessionVariable().inlineCTEReferencedThreshold = 1;
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        String sql = "with cte as (select id, val from cte_inline_tbl) "
                + "select * from cte where id = 1 "
                + "union all select * from cte where id = 2 "
                + "union all select * from cte where 1 = 0";
        try {
            PlanChecker.from(connectContext).checkPlannerResult(sql, planner -> {
                Map<CTEId, Set<LogicalCTEConsumer>> consumers =
                        planner.getCascadesContext().getStatementContext().getCteIdToConsumers();
                Assertions.assertEquals(1, consumers.size());
                Assertions.assertEquals(2, consumers.values().iterator().next().size());
            });
        } finally {
            connectContext.getSessionVariable().cteInlineMode = oldCteInlineMode;
            connectContext.getSessionVariable().inlineCTEReferencedThreshold = oldInlineCteReferencedThreshold;
            connectContext.getSessionVariable().setDisableNereidsRules("");
        }
    }

    @Test
    public void inlineCteWhoseScanHasVirtualColumns() {
        // The score and ANN TopN and the MATCH projection add virtual columns to the scan of the CTE,
        // before the optimizer inlines it.
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        try {
            for (String body : new String[] {
                    "select id, score() as s from cte_inline_text where c1 match 'apple' order by s desc limit 2",
                    "select id from cte_inline_ann order by l2_distance_approximate(embedding, [1.0, 2.0]) limit 2",
                    "select id, c1 match 'apple' as m from cte_inline_text",
                    // The copied scan also outputs the VARIANT subpath, whose slot the copy has mapped.
                    "select id, v['x'] as x, c1 match 'apple' as m from cte_inline_text"}) {
                for (String query : new String[] {"with cte as (%s) select * from cte",
                        "with cte as (%s) select * from cte union all select * from cte where 1 = 0"}) {
                    String sql = String.format(query, body);
                    Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).checkPlannerResult(sql),
                            sql);
                }
            }
        } finally {
            connectContext.getSessionVariable().setDisableNereidsRules("");
        }
    }

    @Test
    public void projectMatchForSharedCte() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + "select * from c where c1 match_phrase 'hello world' union all select * from c where id > 1");
        assertProjectedMatch(plan, "c", 2, 1);
        Assertions.assertEquals(2, plan.getOutput().size(), plan::treeString);
        assertSingleScanMatch(plan);
    }

    @Test
    public void projectIndexedStringArrayForSharedCte() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, tags from cte_inline_array) "
                + "select id from c where tags match_any 'pear' union all select id from c");
        assertProjectedMatch(plan, "c", 2, 1);
        assertSingleScanMatch(plan);
    }

    @Test
    public void shareComplementaryMatchRegardlessOfReaderOrder() {
        String positive = "select id from c where c1 match_phrase 'quick fox brown ~2'";
        String negative = "select id from c where not (c1 match_phrase 'quick fox brown ~2')";
        for (String branches : ImmutableList.of(positive + " union all " + negative,
                negative + " union all " + positive)) {
            Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                    + branches + " union all select id from c");
            assertProjectedMatch(plan, "c", 3, 1);
            assertSingleScanMatch(plan);
            Assertions.assertFalse(hasFilterMatch(plan), plan::treeString);
        }
    }

    @Test
    public void reuseFilterMatchInSelectList() {
        String phrase = "c1 match_phrase 'quick fox brown ~2'";
        String sql = "with c as (select id, c1 from cte_inline_text) "
                + "select id, (" + phrase + ") as hit, (c1 match 'other') as other_hit from c where " + phrase
                + " union all select id, false, false from c";
        Plan plan = projectConsumerMatches(sql);
        assertProjectedMatch(plan, "c", 2, 1);
        List<LogicalProject<?>> projects = plan.collectToList(p -> p instanceof LogicalProject<?> project
                && project.child() instanceof LogicalFilter<?>);
        Assertions.assertEquals(1, projects.size(), plan::treeString);
        LogicalProject<?> project = projects.get(0);
        Map<Slot, Expression> aliases = project.getAliasToProducer();
        Expression hit = aliases.get(project.getOutput().get(1));
        Assertions.assertInstanceOf(Slot.class, hit, plan::treeString);
        Assertions.assertTrue(((LogicalFilter<?>) project.child()).getConjuncts().contains(hit), plan::treeString);
        Assertions.assertInstanceOf(MatchAny.class, aliases.get(project.getOutput().get(2)), plan::treeString);
        Assertions.assertEquals(3, project.getOutput().size(), plan::treeString);
        Assertions.assertEquals("hit", plan.getOutput().get(1).getName(), plan::treeString);
    }

    @Test
    public void reuseMatchInDependentProjection() {
        Plan plan = rewriteMatchCteQuery("with base as (select id, c1 from cte_inline_text), "
                + "c as (select id, c1 as msg, (c1 match_phrase 'quick fox brown ~2') as hit "
                + "from base where id > 0) "
                + "select id, hit from c where msg match_phrase 'quick fox brown ~2' "
                + "union all select id, false from c union all select id, false from base");
        assertSingleScanMatch(plan);
        assertForwardedMatch(plan, "base", 2, false);
        assertNoReaderMatch(plan);
        Assertions.assertEquals(2, plan.getOutput().size(), plan::treeString);
    }

    @Test
    public void carryMatchToProjectionAcrossRowSelectionAndGrouping() {
        for (String clause : ImmutableList.of("order by id limit 1", "group by id, c1")) {
            Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                    + "select id, (msg match_phrase 'quick fox brown ~2') as hit from "
                    + "(select id, c1 as msg from c where c1 match_phrase 'quick fox brown ~2' " + clause + ") q "
                    + "union all select id, false from c");
            assertProjectedMatch(plan, "c", 2, 1);
            assertSingleScanMatch(plan);
            assertNoReaderMatch(plan);
            Assertions.assertEquals(2, plan.getOutput().size(), plan::treeString);
            Assertions.assertTrue(plan.anyMatch(p -> (p instanceof LogicalAggregate<?> || p instanceof LogicalTopN<?>)
                    && ((Plan) p).getOutput().stream().anyMatch(slot -> slot.getDataType() == BooleanType.INSTANCE)),
                    plan::treeString);
        }
    }

    @Test
    public void reuseLaterReaderMatchInSelectAndNegation() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + "select id, (c1 match_phrase 'quick fox brown ~2' using analyzer 'English') as hit from c "
                + "union all select id, false from c "
                + "where not (c1 match_phrase 'quick fox brown ~2' using analyzer 'ENGLISH') "
                + "union all select id, true from c "
                + "where c1 match_phrase 'quick fox brown ~2' using analyzer 'english'");
        assertProjectedMatch(plan, "c", 3, 1);
        assertSingleScanMatch(plan);
        assertNoReaderMatch(plan);
        Assertions.assertEquals(2, plan.getOutput().size(), plan::treeString);
    }

    private void assertNoReaderMatch(Plan plan) {
        Assertions.assertFalse(plan.anyMatch(p -> (p instanceof LogicalFilter<?> || p instanceof LogicalProject<?>)
                && ((Plan) p).getExpressions().stream().anyMatch(e -> e.containsType(Match.class))), plan::treeString);
    }

    @Test
    public void projectMatchOnlyInFinalCteChildrenRewrite() {
        String sql = "with c as (select id, c1 from cte_inline_text) "
                + "select id from c where c1 match 'hello' union all select id from c where id > 1";
        Plan plan = planMatchCteQuery(sql, checker -> {
            checker.applyCustom(new PullUpCteAnchor()).applyCustom(new CTEInline());
            Plan afterInlining = checker.getPlan();
            assertProjectedMatch(afterInlining, "c", 2, 0);
            Assertions.assertTrue(hasFilterMatch(afterInlining), afterInlining::treeString);
            checker.applyCustom(new RewriteCteChildren(ImmutableList.of(), false));
            Plan beforePushdown = checker.getPlan();
            assertProjectedMatch(beforePushdown, "c", 2, 0);
            Assertions.assertTrue(hasFilterMatch(beforePushdown), beforePushdown::treeString);
            checker.applyCustom(new ClearContextStatus());
            checker.applyCustom(RewriteCteChildren.forFinalRewrite(ImmutableList.of(), false));
            return checker.getPlan();
        });
        assertProjectedMatch(plan, "c", 2, 1);
        Assertions.assertFalse(hasFilterMatch(plan), plan::treeString);
    }

    @Test
    public void projectMultipleMatchesWithoutResidualNotNulls() {
        String sql = "with c as (select id, c1 from cte_inline_text) "
                + "select id from c where c1 match 'hello' and c1 match_all 'hello world' and id > 0 "
                + "union all select id from c";
        Plan projected = projectConsumerMatches(sql);
        assertProjectedMatch(projected, "c", 2, 2);
        Assertions.assertFalse(projected.anyMatch(p -> ((Plan) p).getExpressions().stream()
                .anyMatch(ExpressionUtils::isGeneratedNotNull)), projected::treeString);
        Plan rewritten = rewriteMatchCteQuery(sql);
        assertProjectedMatch(rewritten, "c", 2, 2);
        Assertions.assertFalse(rewritten.anyMatch(p -> ((Plan) p).getExpressions().stream()
                .anyMatch(ExpressionUtils::isGeneratedNotNull)), rewritten::treeString);
    }

    @Test
    public void keepSharedMatchUnprojectedWhenScoreIsBound() {
        String sql = "with c as (select id, c1 from cte_inline_text) "
                + "select id, 0.0 as s from c where c1 match 'hello' union all select id, 0.0 as s from c "
                + "union all select id, s from (select id, score() as s from cte_inline_text "
                + "where c1 match 'hello' order by s desc limit 1) scored";
        Plan plan = planMatchCteQuery(sql, checker -> {
            checker.applyCustom(new BindScoreToOlapScan())
                    .applyCustom(new PullUpCteAnchor()).applyCustom(new CTEInline());
            Assertions.assertTrue(checker.getPlan().<LogicalOlapScan>collectToList(LogicalOlapScan.class::isInstance)
                    .stream().anyMatch(scan -> BindScoreToOlapScan.findScoreSlot(scan).isPresent()));
            checker.applyCustom(RewriteCteChildren.forFinalRewrite(ImmutableList.of(), false));
            return checker.getPlan();
        });
        assertProjectedMatch(plan, "c", 2, 0);
    }

    @Test
    public void projectMatchAfterTemporaryMvRewrite() throws Exception {
        createTable("CREATE TABLE cte_match_mv_stage (id INT, msg VARCHAR(100)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES (\"replication_num\" = \"1\")");
        String sql = "with c as (select id, msg from cte_match_mv_stage) "
                + "select id from c where msg match 'hello' union all select id from c where id > 1";
        Plan plan = planMatchCteQuery(sql, checker -> {
            LogicalOlapScan scan = checker.getPlan().<LogicalOlapScan>collectToList(
                    LogicalOlapScan.class::isInstance).get(0);
            // The temporary MV pass enables empty-partition pruning.
            scan.getTable().getPartitions().forEach(p -> p.updateVisibleVersion(p.getVisibleVersion() + 1));
            StatementContext statementContext = checker.getCascadesContext().getStatementContext();
            statementContext.setForceRecordTmpPlan(true);
            checker.rewrite();
            List<Plan> recorded = statementContext.getTmpPlanForMvRewrite();
            Assertions.assertEquals(1, recorded.size());
            Plan temporary = recorded.get(0);
            assertProjectedMatch(temporary, "c", 2, 0);
            Assertions.assertTrue(hasFilterMatch(temporary), temporary::treeString);
            return checker.getPlan();
        });
        assertProjectedMatch(plan, "c", 2, 1);
    }

    @Test
    public void projectMatchForRenamedColumns() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 as source_msg from cte_inline_text) "
                + "select id from (select id, source_msg as msg from c) s where msg match 'hello' "
                + "union all select id from c where id > 1");
        assertProjectedMatch(plan, "c", 2, 1);
    }

    @Test
    public void keepTransitiveDependenciesShared() {
        Plan plan = rewriteMatchCteQuery("with base as (select id, c1 from cte_inline_text), "
                + "c as (select id, c1 as msg from base) "
                + "select id from c where msg match 'hello' "
                + "union all select id from c where id > 1 union all select id from base where id = 1");
        assertProjectedMatch(plan, "c", 2, 1);
        assertForwardedMatch(plan, "base", 2, false);
        assertSingleScanMatch(plan);
    }

    @Test
    public void forwardMatchThroughFilteredDependency() {
        Plan plan = rewriteMatchCteQuery("with base as (select id, c1 from cte_inline_text), "
                + "c as (select id, c1 as msg from base where id > 1) "
                + "select id from c where msg match_phrase 'hello world' "
                + "union all select id from c union all select id from base");
        assertProjectedMatch(plan, "c", 2, 1);
        assertForwardedMatch(plan, "base", 2, false);
        assertSingleScanMatch(plan);
        Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalFilter<?> filter
                && filter.child() instanceof LogicalCTEConsumer consumer && consumer.getName().equals("base")
                && filter.getInputSlots().stream().anyMatch(slot -> slot.getName().equals("id"))), plan::treeString);
    }

    @Test
    public void reuseForwardedMatchInDependencyFilter() {
        Plan plan = rewriteMatchCteQuery("with base as (select id, c1 from cte_inline_text), "
                + "c as (select id, c1 from base where c1 match 'hello') "
                + "select id from c where c1 match 'hello' "
                + "union all select id from c union all select id from base");
        assertProjectedMatch(plan, "c", 2, 1);
        assertForwardedMatch(plan, "base", 2, true);
        assertSingleScanMatch(plan);
    }

    @Test
    public void reuseMatchOutputOnlyForIdenticalPredicates() {
        String sql = "with c as (select id, c1 from cte_inline_text) "
                + "select id from c where c1 match 'hello world' "
                + "union all select id from c where c1 match 'hello world' and id = 1 "
                + "union all select id from c where c1 match_all 'hello world' "
                + "union all select id from c";
        // Inspect the aliases before scan pushdown, while consumers are still in UNION ALL order.
        Plan plan = projectConsumerMatches(sql);
        assertProjectedMatch(plan, "c", 4, 2);
        // The defining alias can be below forwarding projects on the way to the scan.
        Map<Slot, Expression> aliases = new HashMap<>();
        plan.foreach(p -> {
            if (p instanceof LogicalProject<?> project) {
                aliases.putAll(project.getAliasToProducer());
            }
        });
        List<LogicalCTEConsumer> consumers = plan.collectToList(LogicalCTEConsumer.class::isInstance);
        List<Class<? extends Match>> expected = ImmutableList.of(MatchAny.class, MatchAny.class, MatchAll.class);
        for (int i = 0; i < consumers.size(); i++) {
            LogicalCTEConsumer consumer = consumers.get(i);
            List<Slot> booleans = consumer.getOutput().stream()
                    .filter(slot -> slot.getDataType() == BooleanType.INSTANCE).collect(Collectors.toList());
            Assertions.assertEquals(i < expected.size() ? 1 : 0, booleans.size(), plan::treeString);
            if (i < expected.size()) {
                Slot output = consumer.getProducerSlot(booleans.get(0));
                Assertions.assertInstanceOf(expected.get(i), aliases.get(output), plan::treeString);
            }
        }
        assertProjectedMatch(rewriteMatchCteQuery(sql), "c", 4, 2);
    }

    @Test
    public void keepComputedMatchOperandAtConsumer() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, concat(c1, ' suffix') as msg from cte_inline_text) "
                + "select id from c where msg match 'hello suffix' or id = 1 "
                + "union all select id from c where id = 2");
        assertProjectedMatch(plan, "c", 2, 0);
    }

    @Test
    public void keepNestedMatchAtConsumer() {
        for (String predicate : ImmutableList.of("c1 match_phrase_prefix 'hel' or id = -1",
                "if(id = 1, c1 match 'hello', id > 0)", "if(id = 1, not (c1 match 'world'), id > 0)")) {
            Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                    + "select id from c where " + predicate
                    + " union all select id from c where c1 match 'world'");
            assertProjectedMatch(plan, "c", 2, 1);
            Assertions.assertTrue(hasFilterMatch(plan), plan::treeString);
        }
    }

    @Test
    public void projectOnlySafeMatchForMixedConsumers() {
        String consumers = "select id from c where c1 match 'hello' "
                + "union all select id from %s where derived_msg match 'hello suffix' or id = 2 "
                + "union all select id from c";
        assertProjectedMatch(rewriteMatchCteQuery(
                "with c as (select id, c1, concat(c1, ' suffix') as derived_msg from cte_inline_text) "
                        + String.format(consumers, "c")), "c", 3, 1);
        assertProjectedMatch(rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + String.format(consumers, "(select id, concat(c1, ' suffix') as derived_msg from c) s")), "c", 3, 1);
    }

    @Test
    public void ignoreMatchInUnusedProducer() {
        for (String tableSample : new String[] {"", " tablesample(1 rows)"}) {
            Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text" + tableSample + "), "
                    + "unused as (select id from c where c1 match 'hello') "
                    + "select count(*) from c l join c r on l.id = r.id");
            assertProjectedMatch(plan, "c", 2, 0);
        }
    }

    @Test
    public void discoverMatchInReachableProducer() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text), "
                + "used as (select id from c where c1 match 'hello') "
                + "select id from used union all select id from c where id > 1");
        assertProjectedMatch(plan, "c", 2, 1);
    }

    @Test
    public void projectMatchWithoutDuplicatingSample() {
        for (String seed : new String[] {"", " repeatable 0"}) {
            Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text tablesample(1 rows)"
                    + seed + ") select id from c where c1 match 'hello' "
                    + "union all select id from c where id = 1 "
                    + "union all select id from c where id = 2 "
                    + "union all select id from c");
            assertProjectedMatch(plan, "c", 4, 1);
        }
    }

    @Test
    public void projectMatchWithoutDuplicatingRowLimitOrWindow() {
        for (String body : new String[] {
                "select id, c1 from cte_inline_text limit 10",
                "select id, c1 from cte_inline_text order by abs(id) desc, id limit 10",
                "select row_number() over (order by id) as id, c1 from cte_inline_text"}) {
            Plan plan = rewriteMatchCteQuery("with c as (" + body + ") "
                    + "select id from c where c1 match 'hello' union all select id from c");
            assertProjectedMatch(plan, "c", 2, 1);
            assertSingleScanMatch(plan);
            assertNoReaderMatch(plan);
        }
        Plan belowLimit = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text), "
                + "used as (select id from c where c1 match 'hello' order by abs(id) desc, id limit 10) "
                + "select id from used union all select id from c where id = 2");
        assertProjectedMatch(belowLimit, "c", 2, 1);
    }

    @Test
    public void keepMatchWithAnonymousSetOutput() {
        // The set output has no source index/analyzer metadata. Leave it to the
        // normal expression rewrites without synthesizing a producer MATCH.
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + "select id from (select id, c1 from c union all select id, c1 from c) u "
                + "where u.c1 match 'hello' or id = -1");
        assertProjectedMatch(plan, "c", 2, 0);
    }

    @Test
    public void projectIndependentMatchDespiteComputedSetBranch() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text), "
                + "d as (select id, concat(c1, ' suffix') as c1 from cte_inline_text) "
                + "select id from (select id, c1 from c union all select id, c1 from d) u "
                + "where u.c1 match 'hello' or id = 1 "
                + "union all select id from c where c1 match 'hello' union all select id from d");
        assertProjectedMatch(plan, "c", 2, 1);
        assertProjectedMatch(plan, "d", 2, 0);
    }

    @Test
    public void keepCastAliasMatchAtConsumer() {
        // Casting drops the alias's original column metadata on either side.
        assertProjectedMatch(rewriteMatchCteQuery("with c as (select id, msg from cte_inline_varchar) "
                + "select id from (select id, cast(msg as string) as renamed_msg from c) s "
                + "where renamed_msg match 'hello' or id = -1 union all select id from c where id > 1"), "c", 2, 0);
        assertProjectedMatch(rewriteMatchCteQuery(
                "with c as (select id, cast(msg as string) as renamed_msg from cte_inline_varchar) "
                        + "select id from c where renamed_msg match 'hello' or id = -1 "
                        + "union all select id from c where id > 1"), "c", 2, 0);
    }

    @Test
    public void projectMatchInPushableJoinCondition() {
        assertMatchOnJoinInput("join c r on l.id = r.id and l.c1 match 'hello'", 0);
        assertMatchOnJoinInput("join c r on l.id + 1 = r.id and r.c1 match 'world'", 1);
        assertMatchOnJoinInput("left join c r on l.id = r.id and r.c1 match 'hello'", 1);
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + "select l.id from c l left join c r on l.id = r.id and (l.c1 match 'hello' or l.id = 1)");
        assertProjectedMatch(plan, "c", 2, 0);
    }

    private void assertMatchOnJoinInput(String join, int expectedKeyIndex) {
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + "select l.id, r.id from c l " + join);
        assertProjectedMatch(plan, "c", 2, 1);
        List<LogicalJoin<?, ?>> joins = plan.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertEquals(1, joins.size(), plan::treeString);
        // Join reordering can swap the children. Identify each reader by its key in SELECT l.id, r.id.
        Slot expectedKey = plan.getOutput().get(expectedKeyIndex);
        for (Plan input : joins.get(0).children()) {
            List<LogicalCTEConsumer> consumers = input.collectToList(LogicalCTEConsumer.class::isInstance);
            Assertions.assertEquals(1, consumers.size(), plan::treeString);
            Assertions.assertEquals(consumers.get(0).getOutputSet().contains(expectedKey),
                    hasProjectedMatchFilter(input, consumers), plan::treeString);
        }
    }

    @Test
    public void projectWhereMatchOnEligibleJoinSide() {
        String query = "with c as (select id, c1 from cte_inline_text) select l.id, r.id from c l ";
        for (String join : new String[] {"join c r on l.id = r.id where l.c1 match 'hello'",
                "left join c r on l.id = r.id where l.c1 match 'hello'",
                "right join c r on l.id = r.id where r.c1 match 'hello'"}) {
            Plan plan = rewriteMatchCteQuery(query + join);
            assertProjectedMatch(plan, "c", 2, 1);
            Assertions.assertEquals(2, plan.getOutput().size(), plan::treeString);
        }

        // A filter on the nullable side is not eligible while the join remains LEFT OUTER.
        Plan plan = projectConsumerMatches(query + "left join c r on l.id = r.id where r.c1 match 'hello'");
        assertProjectedMatch(plan, "c", 2, 0);
        Assertions.assertTrue(hasFilterMatch(plan), plan::treeString);
    }

    @Test
    public void simplifyOppositeMatchesBeforeProjection() {
        String cte = "with c as (select id, msg from cte_inline_unindexed) ";
        for (String arm : ImmutableList.of(
                "select id from (select id, msg as m from c where not (msg match 'hello')) s where m match 'hello'",
                "select id from (select id, msg as m from c where msg match 'hello') s where not (m match 'hello')",
                "select min(id) from c where msg match 'hello' group by msg having not (msg match 'hello')",
                "select min(id) from c where not (msg match 'hello') group by msg having msg match 'hello'",
                "select l.id from c l join c r on l.id = r.id and not (l.msg match 'hello') "
                        + "where l.msg match 'hello'")) {
            assertNoMatch(rewriteMatchCteQuery(cte + arm + " union all select id from c"));
        }

        // Only the same expression on the same consumer can conflict.
        String negative = "select id from c where not (msg match 'hello') ";
        assertProjectedMatch(rewriteMatchCteQuery(cte + negative
                + "union all select id from c where msg match 'hello'"), "c", 2, 1);
        assertProjectedMatch(rewriteMatchCteQuery(cte + negative
                + "and msg match 'world' union all select id from c"), "c", 2, 1);
        assertProjectedMatch(rewriteMatchCteQuery(cte
                + "select min(id) from c where msg match 'hello' group by msg having not (msg match 'world') "
                + "union all select id from c"), "c", 2, 1);
    }

    @Test
    public void preserveMatchNullRejectionUntilFilterPushdown() {
        for (String branch : new String[] {
                "select id from c where c1 is null and c1 match 'hello'",
                "select l.id from c l join c r on l.id = r.id and l.c1 is null and l.c1 match 'hello'",
                "select l.id from c l join c r on l.id = r.id and l.c1 is null where l.c1 match 'hello'",
                "select l.id from c l join c r on l.id = r.id and l.c1 match 'hello' where l.c1 is null",
                "select id from (select l.id, l.c1 as msg from c l join c r on l.id = r.id "
                        + "and l.c1 match 'hello') s where s.msg is null",
                "select id from (select id, c1 as msg from c where c1 is null) s where s.msg match 'hello'",
                "select min(id) from c where c1 match 'hello' group by c1 having c1 is null"}) {
            String sql = "with c as (select id, c1 from cte_inline_text) " + branch + " union all select id from c";
            assertNoMatch(rewriteMatchCteQuery(sql));
        }
        assertNoMatch(rewriteMatchCteQuery("with b as (select id, c1 from cte_inline_text), "
                + "c as (select id, c1 from b where c1 match 'hello') "
                + "select id from c where c1 is null union all select id from c where c1 is null "
                + "union all select id from b"));

        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + "select id from (select id, c1 from c where id is null) s where s.c1 match 'hello' "
                + "union all select id from c");
        assertProjectedMatch(plan, "c", 2, 1);
    }

    @Test
    public void projectMatchWhenJoinNullCheckDoesNotConstrainItsInput() {
        String query = "with c as (select id, c1 from cte_inline_text) select l.id from c l ";
        for (String join : new String[] {
                "join c r on l.id = r.id and r.c1 is null where l.c1 match 'hello'",
                "join c r on l.id = r.id and l.c1 match 'hello' where r.c1 is null",
                "left join c r on l.id = r.id and r.c1 match 'hello' where r.c1 is null",
                "left join c r on l.id = r.id and l.c1 is null where l.c1 match 'hello'"}) {
            assertProjectedMatch(rewriteMatchCteQuery(query + join), "c", 2, 1);
        }
    }

    @Test
    public void keepUnrelatedMaterializedCte() {
        String cte = "with c as (select id, c1 from cte_inline_text) ";
        String consumers = "select id from c where id = 1 union all select id from c where id = 2";
        assertProjectedMatch(rewriteMatchCteQuery(cte + consumers
                + " union all select id from cte_inline_text where c1 match 'hello'"), "c", 2, 0);
        assertProjectedMatch(rewriteMatchCteQuery(cte + consumers), "c", 2, 0);
        assertProjectedMatch(rewriteMatchCteQuery(
                "with c as (select id, c1 from cte_inline_text where c1 match 'hello') " + consumers), "c", 2, 0);
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text), "
                + "other as (select id, c1 from cte_inline_text) "
                + "select id from c where c1 match 'hello' union all select id from c where id > 1 "
                + "union all select id from other where id = 1 union all select id from other where id = 2");
        assertProjectedMatch(plan, "c", 2, 1);
        assertProjectedMatch(plan, "other", 2, 0);
    }

    @Test
    public void shareNondeterministicProducerAndItsDependency() {
        Plan plan = rewriteMatchCteQuery("with base as (select id, c1 from cte_inline_text), "
                + "c as (select id, c1, rand() as r from base) "
                + "select id, r from c where c1 match 'hello' "
                + "union all select id, r from c union all select id, cast(0 as double) from base");
        assertProjectedMatch(plan, "c", 2, 1);
        assertForwardedMatch(plan, "base", 2, false);
        assertSingleScanMatch(plan);
    }

    private void assertSingleScanMatch(Plan plan) {
        List<LogicalOlapScan> scans = plan.collectToList(LogicalOlapScan.class::isInstance);
        Assertions.assertEquals(1, scans.size(), plan::treeString);
        Assertions.assertEquals(1, scans.get(0).getVirtualColumns().stream()
                .filter(expr -> expr.containsType(Match.class)).count(), plan::treeString);
    }

    private void assertForwardedMatch(Plan plan, String name, int consumerCount, boolean alsoFiltered) {
        List<LogicalCTEConsumer> consumers = assertMatchOutputs(plan, name, consumerCount, 1);
        Assertions.assertEquals(alsoFiltered, hasProjectedMatchFilter(plan, consumers), plan::treeString);
        Assertions.assertEquals(1, consumers.stream().flatMap(c -> c.getOutput().stream())
                .filter(slot -> slot.getDataType() == BooleanType.INSTANCE).count(), plan::treeString);
    }

    private void assertProjectedMatch(Plan plan, String name, int consumerCount, int matchCount) {
        List<LogicalCTEConsumer> consumers = assertMatchOutputs(plan, name, consumerCount, matchCount);
        if (matchCount > 0) {
            Assertions.assertTrue(hasProjectedMatchFilter(plan, consumers), plan::treeString);
        }
    }

    private List<LogicalCTEConsumer> assertMatchOutputs(Plan plan, String name, int consumerCount, int matchCount) {
        List<LogicalCTEConsumer> consumers = plan.collectToList(p -> p instanceof LogicalCTEConsumer
                && ((LogicalCTEConsumer) p).getName().equals(name));
        Assertions.assertEquals(consumerCount, consumers.size(), plan::treeString);
        CTEId cteId = consumers.get(0).getCteId();
        List<LogicalCTEProducer<?>> producers = plan.collectToList(p -> p instanceof LogicalCTEProducer
                && ((LogicalCTEProducer<?>) p).getCteId().equals(cteId));
        Assertions.assertEquals(1, producers.size(), plan::treeString);
        List<Slot> producerOutput = producers.get(0).getOutput();
        Assertions.assertEquals(matchCount, producerOutput.stream()
                .filter(slot -> slot.getDataType() == BooleanType.INSTANCE).count(), plan::treeString);
        for (LogicalCTEConsumer consumer : consumers) {
            Assertions.assertTrue(consumer.getConsumerToProducerOutputMap().values().stream()
                    .filter(slot -> slot.getDataType() == BooleanType.INSTANCE)
                    .allMatch(producerOutput::contains), plan::treeString);
        }
        return consumers;
    }

    private boolean hasProjectedMatchFilter(Plan plan, List<LogicalCTEConsumer> consumers) {
        Set<Slot> matchSlots = consumers.stream().flatMap(c -> c.getOutput().stream())
                .filter(slot -> slot.getDataType() == BooleanType.INSTANCE).collect(Collectors.toSet());
        return plan.anyMatch(p -> p instanceof LogicalFilter
                && ((LogicalFilter<?>) p).getConjuncts().stream()
                .anyMatch(predicate -> predicate.getInputSlots().stream().anyMatch(matchSlots::contains)));
    }

    // Isolate the projection step on an analyzed plan, before scan virtual columns replace the aliases.
    private Plan projectConsumerMatches(String sql) {
        return planMatchCteQuery(sql, checker -> checker.applyCustom(new PullUpCteAnchor())
                .applyCustom(new CTEInline())
                .applyCustom(RewriteCteChildren.forFinalRewrite(ImmutableList.of(), false)).getPlan());
    }

    private void assertNoMatch(Plan rewritten) {
        Assertions.assertFalse(rewritten.anyMatch(p -> ((Plan) p).getExpressions().stream()
                .anyMatch(e -> e.containsType(Match.class))
                || (p instanceof LogicalOlapScan && ((LogicalOlapScan) p).getVirtualColumns().stream()
                        .anyMatch(e -> e.containsType(Match.class)))), rewritten::treeString);
    }

    private Plan rewriteMatchCteQuery(String sql) {
        return planMatchCteQuery(sql, checker -> checker.rewrite().getPlan());
    }

    private static boolean hasFilterMatch(Plan plan) {
        return plan.anyMatch(p -> p instanceof LogicalFilter
                && ((LogicalFilter<?>) p).getConjuncts().stream().anyMatch(e -> e.containsType(Match.class)));
    }

    private Plan planMatchCteQuery(String sql, Function<PlanChecker, Plan> rewrite) {
        boolean oldEnableCteMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        int oldThreshold = connectContext.getSessionVariable().inlineCTEReferencedThreshold;
        int oldInlineMode = connectContext.getSessionVariable().cteInlineMode;
        String oldDisabledRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        connectContext.getSessionVariable().inlineCTEReferencedThreshold = 1;
        connectContext.getSessionVariable().cteInlineMode = -1;
        // These FE UT tables have no data; retain the scans for plan assertions.
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        try {
            return rewrite.apply(PlanChecker.from(connectContext).analyze(sql));
        } finally {
            connectContext.getSessionVariable().enableCTEMaterialize = oldEnableCteMaterialize;
            connectContext.getSessionVariable().inlineCTEReferencedThreshold = oldThreshold;
            connectContext.getSessionVariable().cteInlineMode = oldInlineMode;
            connectContext.getSessionVariable().setDisableNereidsRules(oldDisabledRules);
        }
    }
}
