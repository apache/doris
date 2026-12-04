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

package org.apache.doris.mtmv;

import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.MTMVPartitionDefinition;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class MTMVPartitionReanalysisTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("partition_reanalysis");
        connectContext.setDatabase("partition_reanalysis");
    }

    @Override
    protected void runBeforeEach() {
        createStatementCtx("");
        connectContext.setThreadLocalInfo();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testReanalyzePartitionAlias(boolean union, boolean explicitExpression) throws Exception {
        String suffix = union + "_" + explicitExpression;
        String name = "mv_alias_" + suffix;
        for (int i = 1; i <= 2; i++) {
            createTable("CREATE TABLE source" + i + "_" + suffix
                    + " (dt" + i + " DATETIME NOT NULL, v VARCHAR(10)) "
                    + "DUPLICATE KEY(dt" + i + ") PARTITION BY RANGE(dt" + i + ") "
                    + "(PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) "
                    + "DISTRIBUTED BY HASH(dt" + i + ") BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        }
        String query = "SELECT date_trunc(dt1, 'day') AS trx_date, v FROM source1_" + suffix;
        if (union) {
            query += " UNION ALL SELECT date_trunc(dt2, 'day') AS trx_date, v FROM source2_" + suffix;
            query = "SELECT trx_date, v, count(*) AS cnt FROM (" + query + ") t GROUP BY trx_date, v";
        }
        MTMV mv = createPartitionedMv(name, explicitExpression ? "date_trunc(trx_date, 'day')" : "trx_date", query);
        MTMVPartitionInfo original = mv.getMvPartitionInfo();
        Assertions.assertEquals(MTMVPartitionType.EXPR, original.getPartitionType());
        Assertions.assertEquals("trx_date", original.getPartitionCol());
        String storedExpression = original.getExpr().toSql();
        Assertions.assertFalse(storedExpression.contains("trx_date"), storedExpression);

        alterTableSync("ALTER TABLE source1_" + suffix + " MODIFY COLUMN v VARCHAR(30)");
        if (union) {
            alterTableSync("ALTER TABLE source2_" + suffix + " MODIFY COLUMN v VARCHAR(30)");
        }

        ConnectContext ctx = refreshContext(mv, false);
        MTMVPlanUtil.ensureMTMVQueryUsable(mv, ctx);
        MTMVAnalyzeQueryInfo analyzed = MTMVPlanUtil.analyzeQueryWithSql(mv, ctx);
        Assertions.assertEquals(original.getPartitionCol(), analyzed.getMvPartitionInfo().getPartitionCol());
        Assertions.assertEquals(original.getPctInfos().size(), analyzed.getMvPartitionInfo().getPctInfos().size());
        Assertions.assertTrue(analyzed.getMvPartitionInfo().getPctInfos().containsAll(original.getPctInfos()));
        Assertions.assertEquals(union ? 2 : 1, original.getPctInfos().size());
        Assertions.assertEquals(storedExpression, original.getExpr().toSql());
    }

    @Test
    void testReanalyzeExplicitUnitOverBareAlias() throws Exception {
        createDateSource("explicit_source");
        MTMV mv = createPartitionedMv("explicit_mv", "date_trunc(q, 'month')",
                "SELECT dt AS q, v FROM explicit_source");
        alterTableSync("ALTER TABLE explicit_source MODIFY COLUMN v VARCHAR(30)");
        ConnectContext ctx = refreshContext(mv, false);
        MTMVPlanUtil.ensureMTMVQueryUsable(mv, ctx);
        MTMVPartitionInfo analyzed = MTMVPlanUtil.analyzeQueryWithSql(mv, ctx)
                .getMvPartitionInfo();
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertEquals(mv.getMvPartitionInfo().getPctInfos(), analyzed.getPctInfos());
        Assertions.assertTrue(analyzed.getExpr().toSql().contains("'month'"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReanalyzeCoarserExplicitUnitOverFinerQueryTrunc(boolean unitFirst) throws Exception {
        String suffix = String.valueOf(unitFirst);
        createDateSource("coarser_source_" + suffix);
        String inner = unitFirst ? "date_trunc('hour', dt)" : "date_trunc(dt, 'hour')";
        MTMV mv = createPartitionedMv("coarser_mv_" + suffix, "date_trunc(q, 'day')",
                "SELECT " + inner + " AS q, v FROM coarser_source_" + suffix);
        alterTableSync("ALTER TABLE coarser_source_" + suffix + " MODIFY COLUMN v VARCHAR(30)");
        ConnectContext ctx = refreshContext(mv, false);
        MTMVPlanUtil.ensureMTMVQueryUsable(mv, ctx);
        MTMVPartitionInfo analyzed = MTMVPlanUtil.analyzeQueryWithSql(mv, ctx)
                .getMvPartitionInfo();
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertEquals(mv.getMvPartitionInfo().getPctInfos(), analyzed.getPctInfos());
        Assertions.assertEquals(
                MTMVPartitionExprFactory.getExprService(mv.getMvPartitionInfo().getExpr()),
                MTMVPartitionExprFactory.getExprService(analyzed.getExpr()));
    }

    @Test
    void testReanalyzeAliasedPartitionWithJoin() throws Exception {
        createTable("CREATE TABLE join_fact (dt DATETIME NOT NULL, k INT NOT NULL, v VARCHAR(10)) "
                + "DUPLICATE KEY(dt, k) PARTITION BY RANGE(dt) "
                + "(PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) "
                + "DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        createTable("CREATE TABLE join_dim (k INT NOT NULL, label VARCHAR(10)) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        MTMV mv = createPartitionedMv("join_mv", "trx_date",
                "SELECT date_trunc(f.dt, 'day') AS trx_date, f.v, d.label "
                        + "FROM join_fact f INNER JOIN join_dim d ON f.k = d.k");
        alterTableSync("ALTER TABLE join_fact MODIFY COLUMN v VARCHAR(30)");
        ConnectContext ctx = refreshContext(mv, false);
        MTMVPlanUtil.ensureMTMVQueryUsable(mv, ctx);
        MTMVPartitionInfo analyzed = MTMVPlanUtil.analyzeQueryWithSql(mv, ctx)
                .getMvPartitionInfo();
        Assertions.assertEquals("trx_date", analyzed.getPartitionCol());
        Assertions.assertEquals(mv.getMvPartitionInfo().getPctInfos(), analyzed.getPctInfos());
    }

    @ParameterizedTest
    @CsvSource({
            "day,q,false",
            "week,q,false",
            "quarter,q,false",
            "day,q`day,false",
            "day,q,true",
            "week,q,true",
            "quarter,q,true"
    })
    void testReanalyzeCalendarUnitsAndReversedDateTrunc(String timeUnit, String alias, boolean unitFirst)
            throws Exception {
        String suffix = timeUnit + "_" + alias.replace("`", "_tick_") + "_" + unitFirst;
        String table = "source_unit_" + suffix;
        String name = "mv_unit_" + suffix;
        String quotedAlias = "`" + alias.replace("`", "``") + "`";
        createDateSource(table);
        MTMV mv = createPartitionedMv(name, quotedAlias, "SELECT date_trunc("
                + (unitFirst ? "'" + timeUnit + "', dt" : "dt, '" + timeUnit + "'") + ") AS "
                + quotedAlias + ", v FROM " + table);
        MTMVPartitionInfo original = mv.getMvPartitionInfo();
        Assertions.assertEquals(alias, original.getPartitionCol());

        alterTableSync("ALTER TABLE " + table + " MODIFY COLUMN v VARCHAR(30)");
        ConnectContext ctx = refreshContext(mv, true);
        MTMVPlanUtil.ensureMTMVQueryUsable(mv, ctx);
        MTMVAnalyzeQueryInfo analyzed = MTMVPlanUtil.analyzeQueryWithSql(mv, ctx);
        Assertions.assertEquals(alias, analyzed.getMvPartitionInfo().getPartitionCol());
        Assertions.assertEquals(original.getPctInfos(), analyzed.getMvPartitionInfo().getPctInfos());
    }

    @ParameterizedTest
    @ValueSource(strings = {"q.day", "q`day", "q.day`value"})
    void testReanalyzeQuotedAndDottedAlias(String alias) throws Exception {
        String table = "quoted_source_" + alias.replace(".", "_dot_").replace("`", "_tick_");
        createDateSource(table);
        MTMVPartitionInfo stored = new MTMVPartitionInfo(MTMVPartitionType.EXPR);
        stored.setPartitionCol(alias);
        stored.setExpr(new FunctionCallExpr("date_trunc",
                ImmutableList.of(new SlotRef(null, "dt"), new StringLiteral("day"))));
        MTMVPartitionDefinition definition = MTMVPartitionDefinition.forReanalysis(stored);
        String previousRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().setDisableNereidsRules(CreateMTMVInfo.MTMV_PLANER_DISABLE_RULES);
        try {
            PlanChecker.from(connectContext).checkExplain("SELECT date_trunc(dt, 'day') AS `"
                    + alias.replace("`", "``") + "`, v FROM " + table, planner -> {
                        MTMVPartitionInfo analyzed = definition.analyzeAndTransferToMTMVPartitionInfo(planner);
                        Assertions.assertEquals(alias, analyzed.getPartitionCol());
                        Assertions.assertEquals(1, analyzed.getPctInfos().size());
                        Assertions.assertEquals("dt", analyzed.getPctInfos().get(0).getColName());
                    });
        } finally {
            connectContext.getSessionVariable().setDisableNereidsRules(previousRules);
        }
    }

    @Test
    void testRejectChangedPartitionSourceAndUnit() throws Exception {
        createDateSource("compat_before");
        createDateSource("compat_after");
        createView("CREATE VIEW compat_view AS SELECT date_trunc(dt, 'day') AS q, v FROM compat_before");
        MTMV mv = createPartitionedMv("compat_mv", "q", "SELECT q, v FROM compat_view");

        executeNereidsSql("ALTER VIEW compat_view AS SELECT date_trunc(dt, 'day') AS q, v FROM compat_after");
        JobException sourceFailure = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false)));
        Assertions.assertTrue(sourceFailure.getMessage().contains("partition info changed"),
                sourceFailure.getMessage());

        executeNereidsSql("ALTER VIEW compat_view AS SELECT date_trunc(dt, 'month') AS q, v FROM compat_before");
        Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false)));
    }

    private void createDateSource(String table) throws Exception {
        createTable("CREATE TABLE " + table + " (dt DATETIME NOT NULL, v VARCHAR(10)) "
                + "DUPLICATE KEY(dt) PARTITION BY RANGE(dt) "
                + "(PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) "
                + "DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    private MTMV createPartitionedMv(String name, String partition, String query) throws Exception {
        createMvByNereids("CREATE MATERIALIZED VIEW " + name
                + " BUILD DEFERRED REFRESH AUTO ON MANUAL PARTITION BY (" + partition + ")"
                + " DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ('replication_num' = '1') AS " + query);
        return (MTMV) Env.getCurrentInternalCatalog().getDbOrAnalysisException("partition_reanalysis")
                .getTableOrAnalysisException(name);
    }

    private ConnectContext refreshContext(MTMV mv, boolean disableMergeDateTrunc) {
        ConnectContext context = MTMVPlanUtil.createMTMVContext(mv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE);
        if (disableMergeDateTrunc) {
            context.getSessionVariable().setDisableNereidsExpressionRules("MERGE_DATE_TRUNC");
        }
        return context;
    }
}
