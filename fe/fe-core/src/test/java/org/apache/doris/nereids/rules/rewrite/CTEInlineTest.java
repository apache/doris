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
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.jobs.executor.Rewriter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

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
    public void inlineSimplifiedIvmProducerInNestedCteAndRefreshContext() {
        int oldCteInlineMode = connectContext.getSessionVariable().cteInlineMode;
        int oldInlineCteReferencedThreshold = connectContext.getSessionVariable().inlineCTEReferencedThreshold;
        connectContext.getSessionVariable().cteInlineMode = -1;
        connectContext.getSessionVariable().inlineCTEReferencedThreshold = 0;
        // Nested CTEs: A is a simple scan, B = Aggregate(Consumer A), outer reads both A and B (twice).
        // Marking A as IVM-generated must inline A everywhere (including inside B) after the first
        // RewriteCteChildren pass, keep B shared across a second RewriteCteChildren pass, and refresh
        // the cached producer for B so it matches the rewritten plan with no lingering Consumer A.
        String sql = "with a as (select id, val from cte_inline_tbl), "
                + "b as (select id, sum(val) as s from a group by id) "
                + "select a.id, b1.s, b2.s from a join b b1 on a.id = b1.id join b b2 on a.id = b2.id";
        try {
            LogicalPlan parsed = new NereidsParser().parseSingle(sql);
            StatementContext statementContext = new StatementContext(connectContext, new OriginStatement(sql, 0));
            NereidsPlanner planner = new NereidsPlanner(statementContext);
            planner.planWithLock(parsed, PhysicalProperties.ANY, ExplainCommand.ExplainLevel.ANALYZED_PLAN);
            CascadesContext cascadesContext = planner.getCascadesContext();
            Plan pulled = new PullUpCteAnchor().rewriteRoot(cascadesContext.getRewritePlan(),
                    cascadesContext.getCurrentJobContext());
            Plan afterInitialInline = new CTEInline().rewriteRoot(pulled, cascadesContext.getCurrentJobContext());

            // Locate CTE A (simple scan) and CTE B (aggregate over Consumer A).
            List<LogicalCTEAnchor<?, ?>> anchors = afterInitialInline.collectToList(LogicalCTEAnchor.class::isInstance);
            Assertions.assertEquals(2, anchors.size());
            CTEId cteA = null;
            CTEId cteB = null;
            for (LogicalCTEAnchor<?, ?> anchor : anchors) {
                LogicalCTEProducer<?> producer = (LogicalCTEProducer<?>) anchor.left();
                if (CTEInline.isSimpleScanForIvmCte(producer.child())) {
                    cteA = anchor.getCteId();
                } else {
                    cteB = anchor.getCteId();
                }
            }
            Assertions.assertNotNull(cteA);
            Assertions.assertNotNull(cteB);
            statementContext.addIvmGeneratedCteId(cteA);
            statementContext.addIvmGeneratedCteId(cteB);

            // First pass with inlineSimplifiedIvmProducers=true inlines A (including inside B) and refreshes context.
            Plan afterFirstPass = new RewriteCteChildren(
                    ImmutableList.of(Rewriter.custom(RuleType.COLUMN_PRUNING, ColumnPruning::new)),
                    false, true).rewriteRoot(afterInitialInline, cascadesContext.getCurrentJobContext());
            // Second pass must keep A inlined, B shared, and cached producer B aligned.
            Plan afterSecondPass = new RewriteCteChildren(
                    ImmutableList.of(Rewriter.custom(RuleType.COLUMN_PRUNING, ColumnPruning::new)),
                    false).rewriteRoot(afterFirstPass, cascadesContext.getCurrentJobContext());

            CTEId finalCteA = cteA;
            CTEId finalCteB = cteB;
            List<LogicalCTEAnchor<?, ?>> remainingAnchors =
                    afterSecondPass.collectToList(LogicalCTEAnchor.class::isInstance);
            Assertions.assertEquals(1, remainingAnchors.size(),
                    "Only B should remain anchored after inlining simple IVM producer A");
            Assertions.assertEquals(finalCteB, remainingAnchors.get(0).getCteId());
            List<LogicalCTEConsumer> remainingConsumers =
                    afterSecondPass.collectToList(LogicalCTEConsumer.class::isInstance);
            Assertions.assertTrue(remainingConsumers.stream().noneMatch(c -> c.getCteId().equals(finalCteA)),
                    "No Consumer A should remain anywhere in the plan or inside Producer B");
            Assertions.assertEquals(2,
                    remainingConsumers.stream().filter(c -> c.getCteId().equals(finalCteB)).count(),
                    "CTE B should remain shared by both consumers");
            LogicalCTEProducer<?> planProducerB = (LogicalCTEProducer<?>) remainingAnchors.get(0).left();
            LogicalCTEProducer<?> cachedProducerB = statementContext.getCteProducerByCteId(finalCteB);
            Assertions.assertNotNull(cachedProducerB);
            Assertions.assertTrue(
                    cachedProducerB.collectToList(LogicalCTEConsumer.class::isInstance).isEmpty(),
                    "Cached producer B must not retain stale Consumer A references");
            Assertions.assertEquals(planProducerB.getCteId(), cachedProducerB.getCteId());
        } finally {
            connectContext.getSessionVariable().cteInlineMode = oldCteInlineMode;
            connectContext.getSessionVariable().inlineCTEReferencedThreshold = oldInlineCteReferencedThreshold;
        }
    }
}
