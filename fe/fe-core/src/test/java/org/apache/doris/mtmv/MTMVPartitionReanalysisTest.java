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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Type;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.MTMVPartitionDefinition;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Optional;
import java.util.Set;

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

        // Exercise the same compatibility checks used when refreshing an existing MV after schema change.
        MTMVAnalyzeQueryInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv,
                MTMVPlanUtil.createMTMVContext(mv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE));
        Assertions.assertEquals(original.getPartitionCol(), analyzed.getMvPartitionInfo().getPartitionCol());
        Assertions.assertEquals(original.getPctInfos().size(), analyzed.getMvPartitionInfo().getPctInfos().size());
        Assertions.assertTrue(analyzed.getMvPartitionInfo().getPctInfos().containsAll(original.getPctInfos()));
        Assertions.assertEquals(union ? 2 : 1, original.getPctInfos().size());
        Assertions.assertEquals(storedExpression,
                original.getExpr().accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE));
    }

    @Test
    void testReanalyzeMixedUnion() throws Exception {
        createDateSource("mixed_left");
        createDateSource("mixed_right");
        MTMV mv = createPartitionedMv("mixed_mv", "q",
                "SELECT dt, date_trunc(dt, 'month') AS q, v FROM mixed_left"
                + " UNION ALL SELECT dt, date_trunc(dt, 'quarter') AS q, v FROM mixed_right");
        alterTableSync("ALTER TABLE mixed_left MODIFY COLUMN v VARCHAR(30)");
        alterTableSync("ALTER TABLE mixed_right MODIFY COLUMN v VARCHAR(30)");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)).getMvPartitionInfo();
        Assertions.assertEquals("dt", analyzed.getPartitionCol());
        Assertions.assertEquals(2, analyzed.getPctInfos().size());
        Assertions.assertEquals(Set.copyOf(mv.getMvPartitionInfo().getPctInfos()),
                Set.copyOf(analyzed.getPctInfos()));
    }

    @Test
    void testReanalyzeExplicitUnitOverAlias() throws Exception {
        createDateSource("explicit_source");
        MTMV mv = createPartitionedMv("explicit_mv", "date_trunc(q, 'month')",
                "SELECT dt AS q, v FROM explicit_source");
        alterTableSync("ALTER TABLE explicit_source MODIFY COLUMN v VARCHAR(30)");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)).getMvPartitionInfo();
        Assertions.assertEquals("q", analyzed.getPartitionCol());
        Assertions.assertTrue(analyzed.getExpr().accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE)
                .contains("'month'"));
    }

    @Test
    void testReanalyzeNestedDateTruncWithLegacyLookup() throws Exception {
        createDateSource("nested_source");
        MTMV mv = createPartitionedMv("nested_mv", "q",
                "SELECT dt, date_trunc(date_trunc(dt, 'hour'), 'day') AS q, v FROM nested_source");
        alterTableSync("ALTER TABLE nested_source MODIFY COLUMN v VARCHAR(30)");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)).getMvPartitionInfo();
        Assertions.assertEquals(mv.getMvPartitionInfo().getPctInfos(), analyzed.getPctInfos());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRejectDifferentUnitInUnionBranch(boolean sameSource) throws Exception {
        String left = "unit_left_" + sameSource;
        String right = sameSource ? left : "unit_right_false";
        createDateSource(left);
        if (!sameSource) {
            createDateSource(right);
        }
        String view = "unit_view_" + sameSource;
        String name = "unit_mv_" + sameSource;
        String first = "SELECT date_trunc(dt, 'day') AS q, v FROM " + left;
        createView("CREATE VIEW " + view + " AS " + first
                + " UNION ALL SELECT date_trunc(dt, 'day') AS q, v FROM " + right);
        MTMV mv = createPartitionedMv(name, "q", "SELECT q, v FROM " + view);
        executeNereidsSql("ALTER VIEW " + view + " AS " + first
                + " UNION ALL SELECT date_trunc(dt, 'month') AS q, v FROM " + right);
        JobException failure = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)));
        Assertions.assertTrue(failure.getMessage().contains("Unable to recover the stored partition lineage"));
    }

    @Test
    void testRejectNewPartitionSource() throws Exception {
        createDateSource("source_before");
        createDateSource("source_added");
        String definition = "SELECT date_trunc(dt, 'day') AS q, v FROM source_before";
        createView("CREATE VIEW source_view AS " + definition);
        MTMV mv = createPartitionedMv("source_mv", "q",
                "SELECT q, v FROM source_view");
        executeNereidsSql("ALTER VIEW source_view AS " + definition
                + " UNION ALL SELECT date_trunc(dt, 'day') AS q, v FROM source_added");
        JobException failure = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)));
        Assertions.assertTrue(failure.getMessage().contains("Recovered partition sources differ"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"constant", "topn", "self_join"})
    void testRejectNonPartitionLocalAliasRecovery(String shape) throws Exception {
        String table = "restricted_source_" + shape;
        String view = "restricted_view_" + shape;
        String mvName = "restricted_mv_" + shape;
        createDateSource(table);
        String definition = "SELECT date_trunc(dt, 'day') AS q, v FROM " + table;
        createView("CREATE VIEW " + view + " AS " + definition);
        MTMV mv = createPartitionedMv(mvName, "q", "SELECT q, v FROM " + view);
        String revisedQuery = switch (shape) {
            case "constant" -> definition + " UNION ALL"
                    + " SELECT CAST('2024-01-01 00:00:00' AS DATETIME), CAST('fixed' AS VARCHAR(10))";
            case "topn" -> definition + " ORDER BY dt DESC LIMIT 1";
            case "self_join" -> "SELECT date_trunc(l.dt, 'day') AS q, r.v FROM "
                    + table + " l CROSS JOIN " + table + " r";
            default -> throw new IllegalArgumentException(shape);
        };
        executeNereidsSql("ALTER VIEW " + view + " AS " + revisedQuery);
        JobException failure = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)));
        Assertions.assertTrue(failure.getMessage().contains("unsupported query plan"), failure.getMessage());
    }

    @Test
    void testRejectTimeZoneDependentAliasRecovery() throws Exception {
        createTable("CREATE TABLE zoned_source (ts TIMESTAMPTZ(6) NOT NULL, v VARCHAR(10))"
                + " DUPLICATE KEY(ts) PARTITION BY RANGE(ts)"
                + " (PARTITION p1 VALUES [('2024-01-01 00:00:00 +00:00'), ('2024-01-02 00:00:00 +00:00')))"
                + " DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        createView("CREATE VIEW zoned_view AS SELECT ts AS q, v FROM zoned_source");
        MTMV mv = createPartitionedMv("zoned_mv", "date_trunc(q, 'day')",
                "SELECT q, v FROM zoned_view");
        executeNereidsSql("ALTER VIEW zoned_view AS SELECT date_trunc(ts, 'day') AS q, v FROM zoned_source");
        ConnectContext context = refreshContext(mv);
        context.getSessionVariable().setTimeZone("+08:00");
        JobException failure = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, context));
        Assertions.assertTrue(failure.getMessage().contains("Unable to recover the stored partition lineage"),
                failure.getMessage());
    }

    @Test
    void testRejectPartitionAliasAtDifferentPhysicalPosition() throws Exception {
        createTable("CREATE TABLE ordinal_source (dt DATETIME NOT NULL, other_dt DATETIME NOT NULL)"
                + " DUPLICATE KEY(dt) PARTITION BY RANGE(dt)"
                + " (PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02')))"
                + " DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        createView("CREATE VIEW ordinal_view AS SELECT date_trunc(dt, 'day') AS r,"
                + " date_trunc(dt, 'day') AS q FROM ordinal_source");
        createMvByNereids("CREATE MATERIALIZED VIEW ordinal_mv(q, r)"
                + " BUILD DEFERRED REFRESH AUTO ON MANUAL PARTITION BY (q)"
                + " DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ('replication_num' = '1')"
                + " AS SELECT r, q FROM ordinal_view");
        MTMV mv = (MTMV) Env.getCurrentInternalCatalog().getDbOrAnalysisException("partition_reanalysis")
                .getTableOrAnalysisException("ordinal_mv");
        executeNereidsSql("ALTER VIEW ordinal_view AS SELECT other_dt AS r,"
                + " date_trunc(dt, 'day') AS q FROM ordinal_source");
        JobException failure = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)));
        Assertions.assertTrue(failure.getMessage().contains("stored output position"), failure.getMessage());
    }

    @Test
    void testRejectJoinRemovedByUnrestrictedRewrite() throws Exception {
        for (String table : ImmutableList.of("fk_fact", "fk_ref")) {
            createTable("CREATE TABLE " + table + " (dt DATETIME NOT NULL, id INT NOT NULL, v VARCHAR(10))"
                    + " DUPLICATE KEY(dt, id) PARTITION BY RANGE(dt)"
                    + " (PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02')))"
                    + " DISTRIBUTED BY HASH(dt) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        }
        addConstraint("ALTER TABLE fk_ref ADD CONSTRAINT pk PRIMARY KEY (id)");
        addConstraint("ALTER TABLE fk_fact ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES fk_ref (id)");
        String right = " UNION ALL SELECT date_trunc(dt, 'day') AS q, v FROM fk_ref";
        createView("CREATE VIEW fk_view AS SELECT date_trunc(dt, 'day') AS q, v FROM fk_fact" + right);
        MTMV mv = createPartitionedMv("fk_mv", "q", "SELECT q, v FROM fk_view");
        executeNereidsSql("ALTER VIEW fk_view AS SELECT date_trunc(f.dt, 'day') AS q, f.v "
                + "FROM fk_fact f JOIN fk_ref r ON f.id = r.id" + right);
        String previousRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().setDisableNereidsRules(CreateMTMVInfo.MTMV_PLANER_DISABLE_RULES);
        try {
            PlanChecker.from(connectContext).checkExplain("SELECT q, v FROM fk_view", planner -> {
                Assertions.assertTrue(planner.getAnalyzedPlan().anyMatch(LogicalJoin.class::isInstance));
                Assertions.assertFalse(planner.getRewrittenPlan().anyMatch(LogicalJoin.class::isInstance));
            });
        } finally {
            connectContext.getSessionVariable().setDisableNereidsRules(previousRules);
        }
        JobException failure = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)));
        Assertions.assertTrue(failure.getMessage().contains("unsupported query plan"), failure.getMessage());
    }

    @Test
    void testLegacyAnalysisLeavesStoredMappingValidationToRefresh() throws Exception {
        createDateSource("compatibility_before");
        createDateSource("compatibility_after");
        String viewSql = "SELECT dt, date_trunc(dt, 'day') AS q, v FROM ";
        createView("CREATE VIEW compatibility_view AS " + viewSql + "compatibility_before");
        MTMV mv = createPartitionedMv("compatibility_mv", "q", "SELECT dt, q, v FROM compatibility_view");
        executeNereidsSql("ALTER VIEW compatibility_view AS " + viewSql + "compatibility_after");
        MTMVPartitionInfo analyzed = MTMVPlanUtil.analyzeQueryWithSql(mv, refreshContext(mv), Optional.empty())
                .getMvPartitionInfo();
        Assertions.assertEquals("compatibility_after", analyzed.getPctInfos().get(0).getTableInfo().getTableName());
        JobException failure = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)));
        Assertions.assertTrue(failure.getMessage().contains("partition info changed"), failure.getMessage());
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

    private ConnectContext refreshContext(MTMV mv) {
        ConnectContext context = MTMVPlanUtil.createMTMVContext(mv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE);
        context.getSessionVariable().setDisableNereidsExpressionRules("MERGE_DATE_TRUNC");
        return context;
    }

    @ParameterizedTest
    @CsvSource({"week,q,true", "quarter,q,true", "day,q`day,true",
            "week,q,false", "quarter,q,false", "day,q`day,false"})
    void testReanalyzePartitionBoundary(String timeUnit, String alias, boolean projectBaseColumn) throws Exception {
        checkPartitionBoundary(timeUnit, alias, projectBaseColumn, false);
    }

    @ParameterizedTest
    @CsvSource({"day,true", "day,false", "week,true", "week,false", "quarter,true", "quarter,false"})
    void testReanalyzeReversedDateTrunc(String timeUnit, boolean projectBaseColumn) throws Exception {
        checkPartitionBoundary(timeUnit, "q", projectBaseColumn, true);
    }

    private void checkPartitionBoundary(String timeUnit, String alias, boolean projectBaseColumn,
            boolean unitFirst) throws Exception {
        String suffix = timeUnit + "_" + alias.replace(".", "_dot_").replace("`", "_tick_")
                + "_" + projectBaseColumn + "_" + unitFirst;
        String table = "source_boundary_" + suffix;
        String name = "mv_boundary_" + suffix;
        String quotedAlias = "`" + alias.replace("`", "``") + "`";
        createDateSource(table);
        MTMV mv = createPartitionedMv(name, quotedAlias, "SELECT "
                + (projectBaseColumn ? "dt, " : "") + "date_trunc("
                + (unitFirst ? "'" + timeUnit + "', dt" : "dt, '" + timeUnit + "'") + ") AS "
                + quotedAlias + ", v FROM " + table);
        MTMVPartitionInfo original = mv.getMvPartitionInfo();
        Assertions.assertEquals(alias, original.getPartitionCol());
        String storedExpression = original.getExpr().accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE);

        alterTableSync("ALTER TABLE " + table + " MODIFY COLUMN v VARCHAR(30)");
        if (!projectBaseColumn && timeUnit.equals("week")) {
            JobException failure = Assertions.assertThrows(JobException.class,
                    () -> MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv)));
            Assertions.assertTrue(failure.getMessage().contains("partition lineage for WEEK partitions"),
                    failure.getMessage());
            return;
        }
        MTMVAnalyzeQueryInfo analyzed = MTMVPlanUtil.ensureMTMVQueryUsable(mv, refreshContext(mv));
        Assertions.assertEquals(projectBaseColumn ? "dt" : alias, analyzed.getMvPartitionInfo().getPartitionCol());
        Assertions.assertEquals(original.getPctInfos(), analyzed.getMvPartitionInfo().getPctInfos());
        Assertions.assertEquals(storedExpression,
                original.getExpr().accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE));
    }

    @ParameterizedTest
    @ValueSource(strings = {"q.day", "q`day", "q.day`value"})
    void testQuotedAliasRecovery(String alias) throws Exception {
        String table = "quoted_source_" + alias.replace(".", "_dot_").replace("`", "_tick_");
        createDateSource(table);
        MTMVPartitionInfo stored = new MTMVPartitionInfo(MTMVPartitionType.EXPR);
        stored.setPartitionCol(alias);
        stored.setExpr(new FunctionCallExpr("date_trunc",
                ImmutableList.of(new SlotRef(null, "dt"), new StringLiteral("day")), false));
        stored.setPctInfos(ImmutableList.of(new BaseColInfo("dt", new BaseTableInfo(
                Env.getCurrentInternalCatalog().getDbOrAnalysisException("partition_reanalysis")
                        .getTableOrAnalysisException(table)))));
        MTMVPartitionDefinition definition = MTMVPartitionDefinition.forReanalysis(stored,
                ImmutableList.of(new Column(alias, Type.DATETIMEV2)));
        // Exercise the reconstruction independently of physical table partition-description conversion.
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
}
