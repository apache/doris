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

import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.nereids.rules.exploration.mv.PartitionIncrementMaintainer.PartitionIncrementCheckContext;
import org.apache.doris.nereids.rules.exploration.mv.RelatedTableInfo.RelatedTableColumnInfo;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.MTMVPartitionDefinition;
import org.apache.doris.nereids.types.DateTimeV2Type;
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
        String storedExpression = original.getExpr().accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE);
        Assertions.assertFalse(storedExpression.contains("trx_date"), storedExpression);

        alterTableSync("ALTER TABLE source1_" + suffix + " MODIFY COLUMN v VARCHAR(30)");
        if (union) {
            alterTableSync("ALTER TABLE source2_" + suffix + " MODIFY COLUMN v VARCHAR(30)");
        }

        MTMVAnalyzeQueryInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false));
        Assertions.assertEquals(original.getPartitionCol(), analyzed.getMvPartitionInfo().getPartitionCol());
        Assertions.assertEquals(original.getPctInfos().size(), analyzed.getMvPartitionInfo().getPctInfos().size());
        Assertions.assertTrue(analyzed.getMvPartitionInfo().getPctInfos().containsAll(original.getPctInfos()));
        Assertions.assertEquals(union ? 2 : 1, original.getPctInfos().size());
        Assertions.assertEquals(storedExpression,
                original.getExpr().accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE));
    }

    @Test
    void testReanalyzeExplicitUnitOverBareAlias() throws Exception {
        createDateSource("explicit_source");
        MTMV mv = createPartitionedMv("explicit_mv", "date_trunc(q, 'month')",
                "SELECT dt AS q, v FROM explicit_source");
        alterTableSync("ALTER TABLE explicit_source MODIFY COLUMN v VARCHAR(30)");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false))
                .getMvPartitionInfo();
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertEquals(mv.getMvPartitionInfo().getPctInfos(), analyzed.getPctInfos());
        Assertions.assertTrue(analyzed.getExpr().accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE)
                .contains("'month'"));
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
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false))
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
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false))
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
        MTMVAnalyzeQueryInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, true));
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
                ImmutableList.of(new SlotRef(null, "dt"), new StringLiteral("day")), false));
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRejectInconsistentDateTruncUnitsInUnion(boolean sameTable) throws Exception {
        String left = "union_unit_left_" + sameTable;
        String right = sameTable ? left : "union_unit_right_false";
        createDateSource(left);
        if (!sameTable) {
            createDateSource(right);
        }
        String view = "union_unit_view_" + sameTable;
        String mvName = "union_unit_mv_" + sameTable;
        String firstBranch = "SELECT date_trunc(dt, 'day') AS q, v FROM " + left;
        createView("CREATE VIEW " + view + " AS " + firstBranch
                + " UNION ALL SELECT date_trunc(dt, 'day') AS q, v FROM " + right);
        MTMV mv = createPartitionedMv(mvName, "q", "SELECT q, v FROM " + view);

        // Matching unit across both branches still reanalyzes cleanly.
        MTMVPartitionInfo ok = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false)).getMvPartitionInfo();
        Assertions.assertEquals("q", ok.getPartitionCol());

        // Changing one branch to MONTH must be rejected during both reanalysis and CREATE.
        executeNereidsSql("ALTER VIEW " + view + " AS " + firstBranch
                + " UNION ALL SELECT date_trunc(dt, 'month') AS q, v FROM " + right);
        Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false)));
        Assertions.assertThrows(Exception.class,
                () -> createPartitionedMv(mvName + "_create_fail", "q", "SELECT q, v FROM " + view));

        // Mixing bare DATETIME with date_trunc('day') across UNION ALL branches must also be rejected.
        executeNereidsSql("ALTER VIEW " + view + " AS " + firstBranch
                + " UNION ALL SELECT dt AS q, v FROM " + right);
        Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false)));
        Assertions.assertThrows(Exception.class,
                () -> createPartitionedMv(mvName + "_bare_fail", "q", "SELECT q, v FROM " + view));
    }

    @Test
    void testRejectInconsistentDateTruncUnitsInSharedCteUnion() throws Exception {
        createDateSource("cte_union_source");
        String view = "cte_union_view";
        createView("CREATE VIEW " + view + " AS WITH c AS (SELECT dt, v FROM cte_union_source) "
                + "SELECT date_trunc(dt, 'day') AS q, v FROM c "
                + "UNION ALL SELECT date_trunc(dt, 'day') AS q, v FROM c");
        MTMV mv = createPartitionedMv("cte_union_mv", "q", "SELECT q, v FROM " + view);
        executeNereidsSql("ALTER VIEW " + view + " AS WITH c AS (SELECT dt, v FROM cte_union_source) "
                + "SELECT date_trunc(dt, 'day') AS q, v FROM c "
                + "UNION ALL SELECT date_trunc(dt, 'month') AS q, v FROM c");
        Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false)));
    }

    @Test
    void testRejectConflictingDateTruncInCteSelfJoin() throws Exception {
        createDateSource("cte_join_source");
        String view = "cte_join_view";
        createView("CREATE VIEW " + view + " AS WITH c AS ("
                + "SELECT date_trunc(dt, 'day') AS m, date_trunc(dt, 'day') AS d, v "
                + "FROM cte_join_source GROUP BY dt, v) "
                + "SELECT a.d AS q, a.v FROM c a JOIN c b ON a.d = b.m");
        MTMV mv = createPartitionedMv("cte_join_mv", "q", "SELECT q, v FROM " + view);

        // Consistent DAY truncations across both CTE consumers still pass reanalysis.
        MTMVPartitionInfo ok = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false)).getMvPartitionInfo();
        Assertions.assertEquals("q", ok.getPartitionCol());

        // Altering m to MONTH conflicts with d's DAY truncation on the shared CTE producer slot.
        executeNereidsSql("ALTER VIEW " + view + " AS WITH c AS ("
                + "SELECT date_trunc(dt, 'month') AS m, date_trunc(dt, 'day') AS d, v "
                + "FROM cte_join_source GROUP BY dt, v) "
                + "SELECT a.d AS q, a.v FROM c a JOIN c b ON a.d = b.m");
        Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false)));
    }

    @Test
    void testUnionWithInnerJoinDerivedPartitionKey() throws Exception {
        createDateSource("union_join_a");
        createDateSource("union_join_b");
        createDateSource("union_join_c");
        MTMV mv = createPartitionedMv("union_join_mv", "q",
                "SELECT a.q, b.v FROM (SELECT date_trunc(dt, 'day') AS q FROM union_join_a) a "
                        + "JOIN union_join_b b ON b.dt = a.q "
                        + "UNION ALL SELECT date_trunc(c.dt, 'day') AS q, c.v FROM union_join_c c");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false))
                .getMvPartitionInfo();
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertEquals(3, analyzed.getPctInfos().size());
    }

    @Test
    void testDateV2DayTruncIdentityInUnion() throws Exception {
        for (String table : ImmutableList.of("datev2_union_a", "datev2_union_b")) {
            createTable("CREATE TABLE " + table + " (d DATE NOT NULL, v VARCHAR(10)) "
                    + "DUPLICATE KEY(d) PARTITION BY RANGE(d) "
                    + "(PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) "
                    + "DISTRIBUTED BY HASH(d) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        }
        MTMV mv = createPartitionedMv("datev2_union_mv", "q",
                "SELECT date_trunc(d, 'day') AS q, v FROM datev2_union_a "
                        + "UNION ALL SELECT d AS q, v FROM datev2_union_b");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false))
                .getMvPartitionInfo();
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertEquals(2, analyzed.getPctInfos().size());
    }

    @Test
    void testJoinWithEqualDayAndBarePartitionKeys() throws Exception {
        createDateSource("eq_join_a");
        createDateSource("eq_join_b");
        MTMV mv = createPartitionedMv("eq_join_mv", "q",
                "SELECT a.q, a.dt, b.v FROM (SELECT date_trunc(dt, 'day') AS q, dt FROM eq_join_a) a "
                        + "JOIN eq_join_b b ON a.q = b.dt AND a.dt = b.dt");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false))
                .getMvPartitionInfo();
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertEquals(2, analyzed.getPctInfos().size());
    }

    @Test
    void testJoinOfDayUnionAndBareUnionOverSameTables() throws Exception {
        createDateSource("same_tbl_union_t");
        createDateSource("same_tbl_union_u");
        MTMV mv = createPartitionedMv("same_tbl_union_join_mv", "q",
                "SELECT a.q, b.v FROM ("
                        + "SELECT date_trunc(dt, 'day') AS q FROM same_tbl_union_t "
                        + "UNION ALL SELECT date_trunc(dt, 'day') AS q FROM same_tbl_union_u) a "
                        + "JOIN ("
                        + "SELECT dt, v FROM same_tbl_union_t "
                        + "UNION ALL SELECT dt, v FROM same_tbl_union_u) b ON a.q = b.dt");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false))
                .getMvPartitionInfo();
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertEquals(2, analyzed.getPctInfos().size());
    }

    @Test
    void testDateTruncOnStringListPartitionReachesRangePartitionCheck() throws Exception {
        createTable("CREATE TABLE str_list_part_tbl (day VARCHAR(20) NOT NULL, v INT) "
                + "DUPLICATE KEY(day) PARTITION BY LIST(day) "
                + "(PARTITION p1 VALUES IN ('2024-01-01')) "
                + "DISTRIBUTED BY HASH(day) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        Exception ex = Assertions.assertThrows(Exception.class,
                () -> createPartitionedMv("str_list_part_mv", "date_trunc(day, 'month')",
                        "SELECT day, v FROM str_list_part_tbl"));
        Assertions.assertTrue(ex.getMessage().contains("only support"),
                "Unexpected error message: " + ex.getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRejectUnionWithDerivedOnlyDateTruncMismatch(boolean derivedFirst) throws Exception {
        String suffix = String.valueOf(derivedFirst);
        String t = "union_derived_t_" + suffix;
        String x = "union_derived_x_" + suffix;
        createDateSource(t);
        createTable("CREATE TABLE " + x + " (dt DATETIME NOT NULL, v VARCHAR(10)) "
                + "DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        String bareArm = "SELECT dt AS q, v FROM " + t;
        String derivedArm = "SELECT x.dt AS q, d.v FROM " + x + " x "
                + "JOIN (SELECT date_trunc(dt, 'day') AS k, v FROM " + t + ") d ON x.dt = d.k";
        String query = derivedFirst ? (derivedArm + " UNION ALL " + bareArm) : (bareArm + " UNION ALL " + derivedArm);
        Assertions.assertThrows(Exception.class,
                () -> createPartitionedMv("union_derived_mv_" + suffix, "q", query));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRejectCteSelfJoinUnionWithBareVsDayMismatch(boolean projectRightConsumer) throws Exception {
        String suffix = String.valueOf(projectRightConsumer);
        String t = "cte_self_t_" + suffix;
        String u = "cte_self_u_" + suffix;
        createDateSource(t);
        createDateSource(u);
        String projected = projectRightConsumer ? "b.dt AS q, b.v" : "a.dt AS q, a.v";
        String query = "WITH c AS (SELECT dt, v FROM " + t + " UNION ALL SELECT dt, v FROM " + u + ") "
                + "SELECT " + projected + " FROM c a JOIN c b ON a.dt = b.dt "
                + "UNION ALL SELECT date_trunc(dt, 'day') AS q, v FROM " + t;
        Assertions.assertThrows(Exception.class,
                () -> createPartitionedMv("cte_self_union_mv_" + suffix, "q", query));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDateV2MonthJoinDayIdentityPreservesMonthRollup(boolean dayTableFirst) throws Exception {
        String suffix = String.valueOf(dayTableFirst);
        String srcA = "datev2_month_a_" + suffix;
        String srcB = "datev2_day_b_" + suffix;
        for (String table : ImmutableList.of(srcA, srcB)) {
            createTable("CREATE TABLE " + table + " (d DATE NOT NULL, v VARCHAR(10)) "
                    + "DUPLICATE KEY(d) PARTITION BY RANGE(d) "
                    + "(PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) "
                    + "DISTRIBUTED BY HASH(d) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        }
        String query = dayTableFirst
                ? "SELECT a.q, b.v FROM (SELECT date_trunc(d, 'day') AS x, v FROM " + srcB + ") b "
                        + "JOIN (SELECT date_trunc(d, 'month') AS q FROM " + srcA + ") a ON a.q = b.x"
                : "SELECT a.q, b.v FROM (SELECT date_trunc(d, 'month') AS q FROM " + srcA + ") a "
                        + "JOIN (SELECT date_trunc(d, 'day') AS x, v FROM " + srcB + ") b ON a.q = b.x";
        MTMV mv = createPartitionedMv("datev2_month_day_mv_" + suffix, "q", query);
        String createdExpr = mv.getMvPartitionInfo().getExpr()
                .accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE);
        Assertions.assertTrue(createdExpr.contains("'month'"),
                "Expected month rollup expression, got: " + createdExpr);
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, false))
                .getMvPartitionInfo();
        String reanalyzedExpr = analyzed.getExpr().accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE);
        Assertions.assertTrue(reanalyzedExpr.contains("'month'"),
                "Expected month rollup expression after reanalysis, got: " + reanalyzedExpr);
        Assertions.assertEquals(2, analyzed.getPctInfos().size());
    }

    @Test
    void testRejectMultiColumnListPartitionMismatchAcrossUnion() throws Exception {
        createTable("CREATE TABLE list_two_col_src (d1 INT NOT NULL, d2 INT NOT NULL, v INT) "
                + "DUPLICATE KEY(d1, d2) PARTITION BY LIST(d1, d2) "
                + "(PARTITION p1 VALUES IN (('1', '2')), PARTITION p2 VALUES IN (('2', '1'))) "
                + "DISTRIBUTED BY HASH(d1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        Assertions.assertThrows(Exception.class,
                () -> createPartitionedMv("list_two_col_mv", "q",
                        "SELECT d1 AS q, v FROM list_two_col_src WHERE v = 10 "
                                + "UNION ALL SELECT d2 AS q, v FROM list_two_col_src WHERE v = 20"));
    }

    @Test
    void testRejectSharedCteUnionWithSecondTrackedOutputMismatch() throws Exception {
        createDateSource("cte_multi_out_t");
        createDateSource("cte_multi_out_u");
        boolean prevDisableJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        try {
            Assertions.assertThrows(Exception.class,
                    () -> createPartitionedMv("cte_multi_out_mv", "dt",
                            "WITH c AS ("
                                    + "SELECT dt, date_trunc(dt, 'hour') AS k, v FROM cte_multi_out_t "
                                    + "UNION ALL SELECT dt, date_trunc(dt, 'day') AS k, v FROM cte_multi_out_u) "
                                    + "SELECT a.dt, b.v FROM c a JOIN c b ON a.dt = b.k"));
        } finally {
            connectContext.getSessionVariable().setDisableJoinReorder(prevDisableJoinReorder);
        }
    }

    @Test
    void testRejectFailedUnionInvalidatingEarlierSameTableScan() throws Exception {
        createDateSource("failed_union_t");
        createTable("CREATE TABLE failed_union_x (dt DATETIME NOT NULL, v VARCHAR(10)) "
                + "DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        boolean prevDisableJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        try {
            Assertions.assertThrows(Exception.class,
                    () -> createPartitionedMv("failed_union_mv", "dt",
                            "SELECT a.dt, u.v FROM failed_union_t a JOIN ("
                                    + "SELECT date_trunc(dt, 'day') AS k, v FROM failed_union_t "
                                    + "UNION ALL SELECT dt AS k, v FROM failed_union_x) u ON a.dt = u.k"));
        } finally {
            connectContext.getSessionVariable().setDisableJoinReorder(prevDisableJoinReorder);
        }
    }

    @Test
    void testRepeatedScanPreservesRequiredDayRollup() throws Exception {
        createDateSource("repeat_rollup_t");
        MTMV mv = createPartitionedMv("repeat_rollup_mv", "q",
                "SELECT a.dt AS q, u.v FROM repeat_rollup_t a JOIN ("
                        + "SELECT date_trunc(dt, 'day') AS k, v FROM repeat_rollup_t WHERE v = '1' "
                        + "UNION ALL SELECT date_trunc(dt, 'day') AS k, v FROM repeat_rollup_t WHERE v = '2'"
                        + ") u ON a.dt = u.k");
        String createdExpr = mv.getMvPartitionInfo().getExpr()
                .accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE);
        Assertions.assertTrue(createdExpr.contains("'day'"),
                "Expected day rollup expression, got: " + createdExpr);
    }

    @Test
    void testNestedUnionWithInnerJoinDerivedKeyPasses() throws Exception {
        createDateSource("nested_u_a");
        createDateSource("nested_u_b");
        createDateSource("nested_u_c");
        createDateSource("nested_u_d");
        MTMV mv = createPartitionedMv("nested_u_mv", "q",
                "SELECT a.dt AS q, u.v FROM nested_u_a a JOIN ("
                        + "SELECT b.k, c.v FROM (SELECT date_trunc(dt, 'day') AS k FROM nested_u_b) b "
                        + "JOIN nested_u_c c ON b.k = c.dt "
                        + "UNION ALL SELECT date_trunc(d.dt, 'day') AS k, d.v FROM nested_u_d d"
                        + ") u ON a.dt = u.k");
        Assertions.assertEquals(4, mv.getMvPartitionInfo().getPctInfos().size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReanalyzeDateV2DayIdentityWithoutMergeRule(boolean unitFirst) throws Exception {
        String suffix = String.valueOf(unitFirst);
        String tbl = "datev2_nomerge_t_" + suffix;
        String view = "datev2_nomerge_v_" + suffix;
        createTable("CREATE TABLE " + tbl + " (d DATE NOT NULL, v VARCHAR(10)) "
                + "DUPLICATE KEY(d) PARTITION BY RANGE(d) "
                + "(PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) "
                + "DISTRIBUTED BY HASH(d) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        String expr = unitFirst ? "date_trunc('day', d)" : "date_trunc(d, 'day')";
        createView("CREATE VIEW " + view + " AS SELECT " + expr + " AS q, v FROM " + tbl);
        MTMV mv = createPartitionedMv("datev2_nomerge_mv_" + suffix, "q", "SELECT q, v FROM " + view);
        Assertions.assertEquals(MTMVPartitionType.EXPR, mv.getMvPartitionInfo().getPartitionType());
        Assertions.assertTrue(mv.getMvPartitionInfo().getExpr()
                .accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE).contains("'day'"));
        executeNereidsSql("ALTER VIEW " + view + " AS SELECT " + expr + " AS q, v FROM " + tbl);
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv, true))
                .getMvPartitionInfo();
        Assertions.assertEquals(MTMVPartitionType.EXPR, analyzed.getPartitionType());
        Assertions.assertTrue(analyzed.getExpr()
                .accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE).contains("'day'"));
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertEquals(mv.getMvPartitionInfo().getPctInfos(), analyzed.getPctInfos());
    }

    @Test
    void testRejectNestedFailedUnionThroughSuccessfulArm() throws Exception {
        createDateSource("nested_fail_t");
        createDateSource("nested_fail_b");
        createDateSource("nested_fail_c");
        createTable("CREATE TABLE nested_fail_x (dt DATETIME NOT NULL, v VARCHAR(10)) "
                + "DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        boolean prevDisableJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        try {
            MTMV mv = createPartitionedMv("nested_fail_mv", "dt",
                    "SELECT a.dt, u.v FROM nested_fail_t a JOIN ("
                            + "SELECT b.dt AS k, z.v FROM nested_fail_b b JOIN ("
                            + "SELECT date_trunc(dt, 'day') AS k, v FROM nested_fail_t "
                            + "UNION ALL SELECT dt AS k, v FROM nested_fail_x) z ON b.dt = z.k "
                            + "UNION ALL SELECT dt AS k, v FROM nested_fail_c) u ON a.dt = u.k");
            // nested_fail_t failed in the inner UNION so it must not remain in pctInfos.
            Assertions.assertTrue(mv.getMvPartitionInfo().getPctInfos().stream()
                    .noneMatch(info -> info.getTableInfo().getTableName().equalsIgnoreCase("nested_fail_t")));
        } finally {
            connectContext.getSessionVariable().setDisableJoinReorder(prevDisableJoinReorder);
        }
    }

    @Test
    void testRejectFailedUnionWithRetainedCteProducer() throws Exception {
        createDateSource("cte_fail_t");
        createTable("CREATE TABLE cte_fail_x (dt DATETIME NOT NULL, v VARCHAR(10)) "
                + "DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        boolean prevDisableJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        try {
            Assertions.assertThrows(Exception.class,
                    () -> createPartitionedMv("cte_fail_mv", "dt",
                            "WITH c AS (SELECT dt, v FROM cte_fail_t) "
                                    + "SELECT a.dt, u.v FROM cte_fail_t a JOIN ("
                                    + "SELECT date_trunc(dt, 'day') AS k, v FROM c WHERE v = '1' "
                                    + "UNION ALL SELECT date_trunc(dt, 'day') AS k, v FROM c WHERE v = '2' "
                                    + "UNION ALL SELECT dt AS k, v FROM cte_fail_x) u ON a.dt = u.k"));
        } finally {
            connectContext.getSessionVariable().setDisableJoinReorder(prevDisableJoinReorder);
        }
    }

    @Test
    void testRejectUnionWhenFailedTableDropsArmCoverage() throws Exception {
        createDateSource("cov_t");
        createDateSource("cov_u");
        createTable("CREATE TABLE cov_x (dt DATETIME NOT NULL, v VARCHAR(10)) "
                + "DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        boolean prevDisableJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        try {
            Assertions.assertThrows(Exception.class,
                    () -> createPartitionedMv("cov_mv", "q",
                            "SELECT l.q, r.v FROM ("
                                    + "SELECT dt AS q FROM cov_t UNION ALL SELECT dt AS q FROM cov_u) l "
                                    + "JOIN ("
                                    + "SELECT dt AS k, v FROM cov_t UNION ALL SELECT dt AS k, v FROM cov_x) r "
                                    + "ON l.q = r.k"));
        } finally {
            connectContext.getSessionVariable().setDisableJoinReorder(prevDisableJoinReorder);
        }
    }

    @Test
    void testKeepUnionKeyWhenAuxiliaryEqualityReachesNonPartitionCol() throws Exception {
        for (String tbl : ImmutableList.of("aux_eq_t", "aux_eq_u")) {
            createTable("CREATE TABLE " + tbl + " (dt DATETIME NOT NULL, k DATETIME NOT NULL, v VARCHAR(10)) "
                    + "DUPLICATE KEY(dt, k) PARTITION BY RANGE(dt) "
                    + "(PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02'))) "
                    + "DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        }
        MTMV mv = createPartitionedMv("aux_eq_mv", "dt",
                "WITH c AS (SELECT dt, k, v FROM aux_eq_t UNION ALL SELECT dt, k, v FROM aux_eq_u) "
                        + "SELECT a.dt, b.k, b.v FROM c a JOIN c b ON a.dt = b.dt AND a.dt = b.k");
        Assertions.assertEquals(2, mv.getMvPartitionInfo().getPctInfos().size());
    }

    @Test
    void testRedundantSecondTruncOnDateTimeZeroKeepsFollowBaseTable() throws Exception {
        createDateSource("sec_id_t");
        MTMV mv = createPartitionedMv("sec_id_mv", "q",
                "SELECT a.dt AS q, b.v FROM sec_id_t a "
                        + "JOIN (SELECT date_trunc(dt, 'second') AS k, v FROM sec_id_t) b ON a.dt = b.k");
        Assertions.assertEquals(MTMVPartitionType.FOLLOW_BASE_TABLE, mv.getMvPartitionInfo().getPartitionType());
        Assertions.assertEquals(1, mv.getMvPartitionInfo().getPctInfos().size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPutPartitionAndRefExpressionPreservesOriginalProvenance(boolean originalFirst) {
        SlotReference slot = new SlotReference("dt", DateTimeV2Type.SYSTEM_DEFAULT);
        PartitionIncrementCheckContext ctx = new PartitionIncrementCheckContext(
                slot, null, java.util.Collections.emptyMap(), null,
                PlanChecker.from(connectContext).analyze("SELECT 1").getCascadesContext(), false);
        ctx.getPartitionAndRefExpressionMap().clear();
        RelatedTableColumnInfo original = RelatedTableColumnInfo.of(slot, null, true, false);
        RelatedTableColumnInfo derived = RelatedTableColumnInfo.of(slot, null, false, true);
        derived.setReachRelationCheck(true);
        if (originalFirst) {
            Assertions.assertTrue(ctx.putPartitionAndRefExpression(slot, original));
            Assertions.assertTrue(ctx.putPartitionAndRefExpression(slot, derived));
        } else {
            Assertions.assertTrue(ctx.putPartitionAndRefExpression(slot, derived));
            Assertions.assertTrue(ctx.putPartitionAndRefExpression(slot, original));
        }
        RelatedTableColumnInfo merged = ctx.getPartitionAndRefExpressionMap().get(slot);
        Assertions.assertTrue(merged.isOriginalPartition());
        Assertions.assertTrue(merged.isFromTablePartitionColumn());
        Assertions.assertTrue(merged.isReachRelationCheck());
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
