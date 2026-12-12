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
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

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
        createTable("CREATE TABLE cte_inline_varchar (\n"
                + "  id int NULL,\n"
                + "  msg varchar(100) NULL,\n"
                + "  INDEX idx_msg (msg) USING INVERTED PROPERTIES (\"parser\" = \"english\")\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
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
    public void inlineCteWithMatchFilter() {
        assertMatchCteInlined("with c as (select id, c1 from cte_inline_text) "
                + "select id from c where c1 match_phrase 'hello world' "
                + "union all select id from c where id > 1");
    }

    @Test
    public void inlineCteWithMatchOnRenamedColumn() {
        assertMatchCteInlined("with c as (select id, c1 from cte_inline_text) "
                + "select id from (select id, c1 as msg from c) s where msg match 'hello' "
                + "union all select id from c where id > 1");
    }

    @Test
    public void inlineTransitiveMatchDependencies() {
        assertMatchCteInlined("with base as (select id, c1 from cte_inline_text), "
                + "c as (select id, c1 as msg from base) "
                + "select id from c where msg match 'hello' "
                + "union all select id from c where id > 1 "
                + "union all select id from base where id = 1");
    }

    @Test
    public void keepComputedMatchOperandMaterialized() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, concat(c1, ' suffix') as msg from cte_inline_text) "
                + "select id from c where msg match 'hello suffix' or id = 1 "
                + "union all select id from c where id = 2");
        assertMaterializedConsumers(plan, "c");
    }

    @Test
    public void keepMixedMatchConsumersMaterialized() {
        String consumers = "select id from c where c1 match 'hello' or id = 1 "
                + "union all select id from %s where derived_msg match 'hello suffix' or id = 2 "
                + "union all select id from c";
        assertMaterializedConsumers(rewriteMatchCteQuery(
                "with c as (select id, c1, concat(c1, ' suffix') as derived_msg from cte_inline_text) "
                        + String.format(consumers, "c")), "c", 3);
        assertMaterializedConsumers(rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + String.format(consumers, "(select id, concat(c1, ' suffix') as derived_msg from c) s")), "c", 3);
    }

    @Test
    public void ignoreMatchInUnusedProducer() {
        for (String tableSample : new String[] {"", " tablesample(1 rows)"}) {
            Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text" + tableSample + "), "
                    + "unused as (select id from c where c1 match 'hello') "
                    + "select count(*) from c l join c r on l.id = r.id");
            assertMaterializedConsumers(plan, "c");
        }
    }

    @Test
    public void discoverMatchInReachableProducer() {
        assertMatchCteInlined("with c as (select id, c1 from cte_inline_text), "
                + "used as (select id from c where c1 match 'hello') "
                + "select id from used union all select id from c where id > 1");
    }

    @Test
    public void keepSampledCteMaterialized() {
        for (String seed : new String[] {"", " repeatable 0"}) {
            Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text tablesample(1 rows)"
                    + seed + ") select id from c where c1 match 'hello' or id = -1 "
                    + "union all select id from c where id = 1 "
                    + "union all select id from c where id = 2 "
                    + "union all select id from c");
            assertMaterializedConsumers(plan, "c", 4);
        }
    }

    @Test
    public void keepCteMaterializedWhenRowLimitBlocksMatch() {
        for (String limit : new String[] {"limit 10", "order by abs(id) desc, id limit 10"}) {
            Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text " + limit + ") "
                    + "select id from c where c1 match 'hello' or id = 1 union all select id from c");
            assertMaterializedConsumers(plan, "c");
        }
        // The MATCH in the dependent producer is already below its row limit.
        assertMatchCteInlined("with c as (select id, c1 from cte_inline_text), "
                + "used as (select id from c where c1 match 'hello' order by abs(id) desc, id limit 10) "
                + "select id from used union all select id from c where id = 2");
    }

    @Test
    public void inlineMatchThroughSetOutput() {
        assertMatchCteInlined("with c as (select id, c1 from cte_inline_text) "
                + "select id from (select id, c1 from c union all select id, c1 from c) u "
                + "where u.c1 match 'hello'");
        // Different producers on the two set branches must both be traced.
        assertMatchCteInlined("with c as (select id, c1 from cte_inline_text), "
                + "d as (select id, c1 from cte_inline_text) "
                + "select id from (select id, c1 from c union all select id, c1 from d) u "
                + "where u.c1 match 'hello' "
                + "union all select id from c where id > 1 union all select id from d where id > 1");
    }

    @Test
    public void keepSetOutputWithComputedMatchBranchMaterialized() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text), "
                + "d as (select id, concat(c1, ' suffix') as c1 from cte_inline_text) "
                + "select id from (select id, c1 from c union all select id, c1 from d) u "
                + "where u.c1 match 'hello' or id = 1 "
                + "union all select id from c where id > 1 union all select id from d where id > 1");
        List<LogicalCTEConsumer> consumers = plan.collectToList(p -> p instanceof LogicalCTEConsumer);
        Assertions.assertEquals(4, consumers.size(), plan::treeString);
        Assertions.assertEquals(2, consumers.stream().filter(c -> c.getName().equals("c")).count(), plan::treeString);
        Assertions.assertEquals(2, consumers.stream().filter(c -> c.getName().equals("d")).count(), plan::treeString);
    }

    @Test
    public void inlineCteWithIndependentMatchDespiteComputedSetBranch() {
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text), "
                + "d as (select id, concat(c1, ' suffix') as c1 from cte_inline_text) "
                + "select id from (select id, c1 from c union all select id, c1 from d) u "
                + "where u.c1 match 'hello' or id = 1 "
                + "union all select id from c where c1 match 'hello' union all select id from d");
        assertMaterializedConsumers(plan, "d");
        assertMatchOnOlapScan(plan);
    }

    @Test
    public void inlineMatchThroughCastAlias() {
        assertMatchCteInlined("with c as (select id, msg from cte_inline_varchar) "
                + "select id from (select id, cast(msg as string) as renamed_msg from c) s "
                + "where renamed_msg match 'hello' union all select id from c where id > 1");
        assertMatchCteInlined("with c as (select id, cast(msg as string) as renamed_msg from cte_inline_varchar) "
                + "select id from c where renamed_msg match 'hello' union all select id from c where id > 1");
    }

    @Test
    public void inlineMatchInPushableJoinCondition() {
        for (String join : new String[] {"join c r on l.id = r.id and l.c1 match 'hello'",
                "join c r on l.id = r.id and r.c1 match 'hello'",
                "left join c r on l.id = r.id and r.c1 match 'hello'"}) {
            assertMatchCteInlined("with c as (select id, c1 from cte_inline_text) select l.id from c l " + join);
        }
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text) "
                + "select l.id from c l left join c r on l.id = r.id and (l.c1 match 'hello' or l.id = 1)");
        assertMaterializedConsumers(plan, "c");
    }

    @Test
    public void keepUnrelatedMaterializedCte() {
        String cte = "with c as (select id, c1 from cte_inline_text) ";
        String consumers = "select id from c where id = 1 union all select id from c where id = 2";
        // MATCH on another scan of the same table, even with the same column name,
        // must not force the CTE to be inlined.
        assertMaterializedConsumers(rewriteMatchCteQuery(cte + consumers
                + " union all select id from cte_inline_text where c1 match 'hello'"), "c");
        assertMaterializedConsumers(rewriteMatchCteQuery(cte + consumers), "c");
        assertMaterializedConsumers(rewriteMatchCteQuery(
                "with c as (select id, c1 from cte_inline_text where c1 match 'hello') " + consumers), "c");
        // Only the CTE whose output column is used by MATCH should be inlined.
        Plan plan = rewriteMatchCteQuery("with c as (select id, c1 from cte_inline_text), "
                + "other as (select id, c1 from cte_inline_text) "
                + "select id from c where c1 match 'hello' union all select id from c where id > 1 "
                + "union all select id from other where id = 1 union all select id from other where id = 2");
        assertMaterializedConsumers(plan, "other");
        assertMatchOnOlapScan(plan);
    }

    @Test
    public void keepNondeterministicCteWithMatch() {
        String sql = "with c as (select id, c1, rand() as r from cte_inline_text) "
                + "select id, r from c where c1 match 'hello' "
                + "union all select id, r from c where id > 1";
        // Inlining would evaluate RAND independently on each consumer instead of
        // sharing the value; the existing materialization restriction still applies.
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> rewriteMatchCteQuery(sql));
        Assertions.assertTrue(exception.getMessage().contains("Not support match in LogicalCteConsumer"),
                exception.getMessage());
    }

    private void assertMatchCteInlined(String sql) {
        Plan plan = rewriteMatchCteQuery(sql);
        Assertions.assertFalse(plan.containsType(LogicalCTEConsumer.class), plan::treeString);
        assertMatchOnOlapScan(plan);
    }

    private void assertMatchOnOlapScan(Plan plan) {
        Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalFilter && p.child(0) instanceof LogicalOlapScan
                && ((LogicalFilter<?>) p).getConjuncts().stream().anyMatch(Match.class::isInstance)), plan::treeString);
    }

    private void assertMaterializedConsumers(Plan plan, String name) {
        assertMaterializedConsumers(plan, name, 2);
    }

    private void assertMaterializedConsumers(Plan plan, String name, int count) {
        List<LogicalCTEConsumer> consumers = plan.collectToList(p -> p instanceof LogicalCTEConsumer);
        Assertions.assertEquals(count, consumers.size(), plan::treeString);
        Assertions.assertTrue(consumers.stream().allMatch(c -> c.getName().equals(name)), plan::treeString);
    }

    private Plan rewriteMatchCteQuery(String sql) {
        boolean oldEnableCteMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        int oldThreshold = connectContext.getSessionVariable().inlineCTEReferencedThreshold;
        String oldDisabledRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        connectContext.getSessionVariable().inlineCTEReferencedThreshold = 1;
        // These FE UT tables have no data; retain the scans for plan assertions.
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        try {
            return PlanChecker.from(connectContext).analyze(sql).rewrite().getPlan();
        } finally {
            connectContext.getSessionVariable().enableCTEMaterialize = oldEnableCteMaterialize;
            connectContext.getSessionVariable().inlineCTEReferencedThreshold = oldThreshold;
            connectContext.getSessionVariable().setDisableNereidsRules(oldDisabledRules);
        }
    }
}
