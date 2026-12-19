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

package org.apache.doris.nereids.parser;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.StmtType;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.mtmv.MTMVRefreshEnum.BuildMode;
import org.apache.doris.mtmv.ivm.IvmDryRunLimit;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundOneRowRelation;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.exceptions.SyntaxParseException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsFalse;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.IsTrue;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.functions.generator.Unnest;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.commands.AlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.CancelAlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateMaterializedViewCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateViewCommand;
import org.apache.doris.nereids.trees.plans.commands.DeleteFromUsingCommand;
import org.apache.doris.nereids.trees.plans.commands.DropTableCommand;
import org.apache.doris.nereids.trees.plans.commands.ExecuteActionCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.RefreshMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.UpdateCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.AlterTableOp;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateIndexOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.IndexDefinition;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeIntoCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class NereidsParserTest extends ParserTestBase {

    @Test
    public void testParsePropertiesRejectsTrailingTokens() {
        NereidsParser parser = new NereidsParser();
        for (String suffix : new String[] {" trailing_tokens", " ;", " )", " @", " \"extra\"=\"value\""}) {
            Assertions.assertThrows(ParseException.class,
                    () -> parser.parseProperties("\"parser\" = \"unicode\"" + suffix), suffix);
        }
    }

    @Test
    public void testParseProperties() {
        NereidsParser parser = new NereidsParser();
        Assertions.assertEquals(ImmutableMap.of("parser", "unicode"),
                parser.parseProperties("\"parser\" = \"unicode\""));
        Assertions.assertEquals(ImmutableMap.of("parser", "unicode", "support_phrase", "true"),
                parser.parseProperties("\"parser\" = \"unicode\", \"support_phrase\" = \"true\""));
        Assertions.assertEquals(ImmutableMap.of("parser", "unicode"),
                parser.parseProperties(" \"parser\" = \"unicode\" /* comment */ \n -- comment\n"));
    }

    @Test
    public void testParseMultiple() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "SELECT b FROM test;;;;SELECT a FROM test;";
        List<Pair<LogicalPlan, StatementContext>> logicalPlanList = nereidsParser.parseMultiple(sql);
        Assertions.assertEquals(2, logicalPlanList.size());
    }

    @Test
    public void testParseMultipleError() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "SELECT b FROM test SELECT a FROM test;";
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> nereidsParser.parseMultiple(sql));
    }

    @Test
    public void testSingle() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "SELECT * FROM test;";
        Exception exceptionOccurred = null;
        try {
            nereidsParser.parseSingle(sql);
        } catch (Exception e) {
            exceptionOccurred = e;
            e.printStackTrace();
        }
        Assertions.assertNull(exceptionOccurred);
    }

    @Test
    public void testRefreshMtmvDryRunLimitClause() {
        NereidsParser nereidsParser = new NereidsParser();

        RefreshMTMVCommand noLimit = (RefreshMTMVCommand) nereidsParser.parseSingle(
                "REFRESH MATERIALIZED VIEW mv INCREMENTAL WITH DRY RUN");
        Assertions.assertTrue(noLimit.isDryRun());
        Assertions.assertTrue(noLimit.getDryRunLimit().isEmpty());

        RefreshMTMVCommand limit = (RefreshMTMVCommand) nereidsParser.parseSingle(
                "REFRESH MATERIALIZED VIEW mv INCREMENTAL WITH DRY RUN LIMIT 10");
        Assertions.assertEquals(new IvmDryRunLimit(0, 10).toString(),
                limit.getDryRunLimit().get().toString());

        RefreshMTMVCommand offsetLimit = (RefreshMTMVCommand) nereidsParser.parseSingle(
                "REFRESH MATERIALIZED VIEW mv INCREMENTAL WITH DRY RUN LIMIT 3, 10");
        Assertions.assertEquals(new IvmDryRunLimit(3, 10).toString(),
                offsetLimit.getDryRunLimit().get().toString());

        RefreshMTMVCommand offsetKeywordLimit = (RefreshMTMVCommand) nereidsParser.parseSingle(
                "REFRESH MATERIALIZED VIEW mv INCREMENTAL WITH DRY RUN LIMIT 10 OFFSET 3");
        Assertions.assertEquals(new IvmDryRunLimit(3, 10).toString(),
                offsetKeywordLimit.getDryRunLimit().get().toString());

        RefreshMTMVCommand ordinaryRefresh = (RefreshMTMVCommand) nereidsParser.parseSingle(
                "REFRESH MATERIALIZED VIEW mv INCREMENTAL");
        Assertions.assertFalse(ordinaryRefresh.isDryRun());
    }

    @Test
    public void testParseTableIncrScanParams() {
        NereidsParser nereidsParser = new NereidsParser();

        UnboundRelation minDeltaRelation = findFirstUnboundRelation(nereidsParser.parseSingle(
                "select * from tbl5@incr('startTimestamp' = '2026-05-25 20:51:28', "
                        + "\"endTimestamp\" = \"2026-05-25 20:54:00\", "
                        + "\"incrementType\" = \"MIN_DELTA\")"));
        Assertions.assertNotNull(minDeltaRelation);
        TableScanParams minDeltaScanParams = minDeltaRelation.getScanParams();
        Assertions.assertEquals("incr", minDeltaScanParams.getParamType());
        Assertions.assertEquals("2026-05-25 20:51:28",
                minDeltaScanParams.getMapParams().get("startTimestamp"));
        Assertions.assertEquals("2026-05-25 20:54:00",
                minDeltaScanParams.getMapParams().get("endTimestamp"));
        Assertions.assertEquals("MIN_DELTA",
                minDeltaScanParams.getMapParams().get("incrementType"));

        UnboundRelation appendOnlyRelation = findFirstUnboundRelation(nereidsParser.parseSingle(
                "select * from tbl5@incr('startTimestamp' = '2026-05-25 20:51:28', "
                        + "\"endTimestamp\" = \"2026-05-25 20:54:00\", "
                        + "\"incrementType\" = \"APPEND_ONLY\")"));
        Assertions.assertNotNull(appendOnlyRelation);
        Assertions.assertEquals("APPEND_ONLY",
                appendOnlyRelation.getScanParams().getMapParams().get("incrementType"));

        UnboundRelation detailWithRangeRelation = findFirstUnboundRelation(nereidsParser.parseSingle(
                "select * from tbl5@incr('startTimestamp' = '2026-05-25 20:51:28', "
                        + "\"endTimestamp\" = \"2026-05-25 20:54:00\", "
                        + "\"incrementType\" = \"DETAIL\")"));
        Assertions.assertNotNull(detailWithRangeRelation);
        Assertions.assertEquals("2026-05-25 20:51:28",
                detailWithRangeRelation.getScanParams().getMapParams().get("startTimestamp"));
        Assertions.assertEquals("2026-05-25 20:54:00",
                detailWithRangeRelation.getScanParams().getMapParams().get("endTimestamp"));
        Assertions.assertEquals("DETAIL",
                detailWithRangeRelation.getScanParams().getMapParams().get("incrementType"));

        UnboundRelation detailWithStartRelation = findFirstUnboundRelation(nereidsParser.parseSingle(
                "select * from tbl5@incr('startTimestamp' = '2026-05-25 20:51:28', "
                        + "\"incrementType\" = \"DETAIL\")"));
        Assertions.assertNotNull(detailWithStartRelation);
        Assertions.assertEquals("2026-05-25 20:51:28",
                detailWithStartRelation.getScanParams().getMapParams().get("startTimestamp"));
        Assertions.assertEquals("DETAIL",
                detailWithStartRelation.getScanParams().getMapParams().get("incrementType"));
        Assertions.assertFalse(detailWithStartRelation.getScanParams().getMapParams().containsKey("endTimestamp"));

        UnboundRelation detailOnlyRelation = findFirstUnboundRelation(
                nereidsParser.parseSingle("select * from tbl5@incr(\"incrementType\" = \"DETAIL\")"));
        Assertions.assertNotNull(detailOnlyRelation);
        Assertions.assertEquals("DETAIL",
                detailOnlyRelation.getScanParams().getMapParams().get("incrementType"));
        Assertions.assertFalse(detailOnlyRelation.getScanParams().getMapParams().containsKey("startTimestamp"));

        UnboundRelation emptyIncrRelation = findFirstUnboundRelation(
                nereidsParser.parseSingle("select * from tbl5@incr()"));
        Assertions.assertNotNull(emptyIncrRelation);
        Assertions.assertEquals("incr", emptyIncrRelation.getScanParams().getParamType());
        Assertions.assertTrue(emptyIncrRelation.getScanParams().getMapParams().isEmpty());
    }

    @Test
    public void testParseTableOptionsParams() {
        NereidsParser nereidsParser = new NereidsParser();
        UnboundRelation relation = findFirstUnboundRelation(nereidsParser.parseSingle(
                "select * from paimon_catalog.test_db.`orders$files`"
                        + "@options('scan.snapshot-id'='12345', 'scan.mode'='from-snapshot')"));

        Assertions.assertNotNull(relation);
        Assertions.assertNotNull(relation.getScanParams());
        Assertions.assertEquals("options", relation.getScanParams().getParamType());
        Assertions.assertEquals(
                ImmutableMap.of("scan.snapshot-id", "12345", "scan.mode", "from-snapshot"),
                relation.getScanParams().getMapParams());
    }

    @Test
    public void testRejectOptionsWithoutKeyValuePairs() {
        NereidsParser nereidsParser = new NereidsParser();
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> nereidsParser.parseSingle("select * from t@options()"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> nereidsParser.parseSingle("select * from t@options(foo, bar)"));
    }

    @Test
    public void testCreateViewParserPreservesTableOptions() {
        NereidsParser nereidsParser = new NereidsParser();
        UnboundRelation relation = findFirstUnboundRelation(nereidsParser.parseForCreateView(
                "select * from paimon_catalog.test_db.orders"
                        + "@options('scan.snapshot-id'='1')"));

        Assertions.assertNotNull(relation);
        Assertions.assertNotNull(relation.getScanParams());
        Assertions.assertEquals(
                ImmutableMap.of("scan.snapshot-id", "1"),
                relation.getScanParams().getMapParams());
    }

    @Test
    public void testRejectOptionsInBaseTableRefCommand() {
        NereidsParser nereidsParser = new NereidsParser();
        ParseException exception = Assertions.assertThrows(ParseException.class,
                () -> nereidsParser.parseSingle(
                        "show replica distribution from db1.t"
                                + "@options('scan.snapshot-id'='1')"));
        Assertions.assertTrue(exception.getMessage().contains(
                "OPTIONS scan params are only supported in query relations"));
    }

    @Test
    public void testParseIndependentDataTableOptionsParams() {
        NereidsParser nereidsParser = new NereidsParser();
        Plan plan = nereidsParser.parseSingle(
                "select * from paimon_catalog.test_db.orders"
                        + "@options('scan.snapshot-id'='1') left_orders "
                        + "join paimon_catalog.test_db.orders"
                        + "@options('scan.snapshot-id'='2') right_orders "
                        + "on left_orders.id = right_orders.id");

        List<UnboundRelation> relations = new ArrayList<>();
        collectUnboundRelations(plan, relations);
        Assertions.assertEquals(2, relations.size());
        Assertions.assertEquals(
                ImmutableMap.of("scan.snapshot-id", "1"),
                relations.get(0).getScanParams().getMapParams());
        Assertions.assertEquals(
                ImmutableMap.of("scan.snapshot-id", "2"),
                relations.get(1).getScanParams().getMapParams());
    }

    @Test
    public void testRejectConflictingTableScanParams() {
        NereidsParser nereidsParser = new NereidsParser();
        Assertions.assertThrows(ParseException.class, () -> nereidsParser.parseSingle(
                "select * from paimon_catalog.test_db.orders"
                        + "@options('scan.snapshot-id'='1')"
                        + "@options('scan.snapshot-id'='2')"));
        Assertions.assertThrows(ParseException.class, () -> nereidsParser.parseSingle(
                "select * from paimon_catalog.test_db.orders@incr("
                        + "'startSnapshotId'=1, 'endSnapshotId'=2)"
                        + "@options('scan.snapshot-id'='1')"));
    }

    @Test
    public void testOptionsHintIsNotTableScanParams() {
        NereidsParser nereidsParser = new NereidsParser();
        UnboundRelation relation = findFirstUnboundRelation(nereidsParser.parseSingle(
                "select * from paimon_catalog.test_db.orders "
                        + "/*+ OPTIONS('scan.snapshot-id'='1') */"));

        Assertions.assertNotNull(relation);
        Assertions.assertNull(relation.getScanParams());
    }

    @Test
    public void testErrorListener() {
        parsePlan("select * from t1 where a = 1 illegal_symbol")
                .assertThrowsExactly(SyntaxParseException.class)
                .assertMessageEquals("\nextraneous input 'illegal_symbol' expecting {<EOF>, ';'}(line 1, pos 29)\n");
    }

    @Test
    public void testCancelAlterTableWithoutJobIdsBuildsEmptyJobIdList() {
        NereidsParser nereidsParser = new NereidsParser();
        Plan plan = nereidsParser.parseSingle("CANCEL ALTER TABLE ROLLUP FROM db1.tbl1");
        Assertions.assertInstanceOf(CancelAlterTableCommand.class, plan);
        CancelAlterTableCommand command = (CancelAlterTableCommand) plan;
        Assertions.assertTrue(command.getAlterJobIdList().isEmpty());
    }

    @Test
    public void testQuotedIdentifierNormalization() {
        parsePlan("select `AD``D` from t1 where a = 1")
                .matches(
                        logicalProject().when(p -> "AD`D".equals(p.getProjects().get(0).getName()))
                );
    }

    @Test
    public void testParseCTE() {
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan;
        String cteSql1 = "with t1 as (select s_suppkey from supplier where s_suppkey < 10) select * from t1";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(cteSql1).child(0);
        Assertions.assertEquals(PlanType.LOGICAL_CTE, logicalPlan.getType());
        Assertions.assertEquals(((LogicalCTE<?>) logicalPlan).getAliasQueries().size(), 1);

        String cteSql2 = "with t1 as (select s_suppkey from supplier), t2 as (select s_suppkey from t1) select * from t2";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(cteSql2).child(0);
        Assertions.assertEquals(PlanType.LOGICAL_CTE, logicalPlan.getType());
        Assertions.assertEquals(((LogicalCTE<?>) logicalPlan).getAliasQueries().size(), 2);

        String cteSql3 = "with t1 (keyy, name) as (select s_suppkey, s_name from supplier) select * from t1";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(cteSql3).child(0);
        Assertions.assertEquals(PlanType.LOGICAL_CTE, logicalPlan.getType());
        Assertions.assertEquals(((LogicalCTE<?>) logicalPlan).getAliasQueries().size(), 1);
        Optional<List<String>> columnAliases = ((LogicalCTE<?>) logicalPlan).getAliasQueries().get(0).getColumnAliases();
        Assertions.assertEquals(columnAliases.get().size(), 2);
    }

    @Test
    public void testParseWindowFunctions() {
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan;
        String windowSql1 = "select k1, rank() over(partition by k1 order by k1) as ranking from t1";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(windowSql1).child(0);
        Assertions.assertEquals(PlanType.LOGICAL_PROJECT, logicalPlan.getType());
        Assertions.assertEquals(((LogicalProject<?>) logicalPlan).getProjects().size(), 2);

        String windowSql2 = "select k1, sum(k2), rank() over(partition by k1 order by k1) as ranking from t1 group by k1";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(windowSql2).child(0);
        Assertions.assertEquals(PlanType.LOGICAL_AGGREGATE, logicalPlan.getType());
        Assertions.assertEquals(((LogicalAggregate<?>) logicalPlan).getOutputExpressions().size(), 3);

        String windowSql3 = "select rank() over from t1";
        parsePlan(windowSql3).assertThrowsExactly(SyntaxParseException.class)
                    .assertMessageContains("mismatched input 'from' expecting '('");
    }

    @Test
    public void testExplainNormal() {
        String sql = "explain select `AD``D` from t1 where a = 1";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertTrue(logicalPlan instanceof ExplainCommand);
        ExplainCommand explainCommand = (ExplainCommand) logicalPlan;
        ExplainLevel explainLevel = explainCommand.getLevel();
        Assertions.assertEquals(ExplainLevel.NORMAL, explainLevel);
        logicalPlan = (LogicalPlan) explainCommand.getLogicalPlan().child(0);
        LogicalProject<Plan> logicalProject = (LogicalProject) logicalPlan;
        Assertions.assertEquals("AD`D", logicalProject.getProjects().get(0).getName());
    }

    @Test
    public void testExplainVerbose() {
        String sql = "explain verbose select `AD``D` from t1 where a = 1";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(sql);
        ExplainCommand explainCommand = (ExplainCommand) logicalPlan;
        ExplainLevel explainLevel = explainCommand.getLevel();
        Assertions.assertEquals(ExplainLevel.VERBOSE, explainLevel);
    }

    @Test
    public void testExplainTree() {
        String sql = "explain tree select `AD``D` from t1 where a = 1";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(sql);
        ExplainCommand explainCommand = (ExplainCommand) logicalPlan;
        ExplainLevel explainLevel = explainCommand.getLevel();
        Assertions.assertEquals(ExplainLevel.TREE, explainLevel);
    }

    @Test
    public void testExplainGraph() {
        String sql = "explain graph select `AD``D` from t1 where a = 1";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(sql);
        ExplainCommand explainCommand = (ExplainCommand) logicalPlan;
        ExplainLevel explainLevel = explainCommand.getLevel();
        Assertions.assertEquals(ExplainLevel.GRAPH, explainLevel);
    }

    @Test
    public void testReplayerIsIdentifier() {
        NereidsParser nereidsParser = new NereidsParser();
        Assertions.assertThrows(ParseException.class,
                () -> nereidsParser.parseSingle("plan replayer dump select `AD``D` from t1 where a = 1"));
        Assertions.assertThrows(ParseException.class,
                () -> nereidsParser.parseSingle("plan replayer play 'path'"));
        // REPLAYER and PLAY are no longer keywords, so they are ordinary identifiers.
        Assertions.assertDoesNotThrow(() -> nereidsParser.parseSingle("select replayer from replayer"));
        Assertions.assertDoesNotThrow(() -> nereidsParser.parseSingle(
                "select replayer.replayer as replayer from replayer"));
        Assertions.assertDoesNotThrow(() -> nereidsParser.parseSingle("select pLaY from play"));
        Assertions.assertDoesNotThrow(() -> nereidsParser.parseSingle("select play.play as play from play"));
    }

    @Test
    public void testParseSQL() {
        String sql = "select `AD``D` from t1 where a = 1;explain graph select `AD``D` from t1 where a = 1;";
        NereidsParser nereidsParser = new NereidsParser();
        List<StatementBase> statementBases = nereidsParser.parseSQL(sql);
        Assertions.assertEquals(2, statementBases.size());
        Assertions.assertTrue(statementBases.get(0) instanceof LogicalPlanAdapter);
        Assertions.assertTrue(statementBases.get(1) instanceof LogicalPlanAdapter);
        LogicalPlan logicalPlan0 = (LogicalPlan) ((LogicalPlanAdapter) statementBases.get(0)).getLogicalPlan().child(0);
        LogicalPlan logicalPlan1 = ((LogicalPlanAdapter) statementBases.get(1)).getLogicalPlan();
        Assertions.assertTrue(logicalPlan0 instanceof LogicalProject);
        Assertions.assertTrue(logicalPlan1 instanceof ExplainCommand);
    }

    @Test
    public void testParseJoin() {
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan;
        LogicalJoin logicalJoin;

        String innerJoin1 = "SELECT t1.a FROM t1 INNER JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(innerJoin1).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.INNER_JOIN, logicalJoin.getJoinType());

        String innerJoin2 = "SELECT t1.a FROM t1 JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(innerJoin2).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.INNER_JOIN, logicalJoin.getJoinType());

        String asofInnerJoin = "SELECT t1.a FROM t1 ASOF INNER JOIN t2 MATCH_CONDITION(t1.dt < t2.dt) ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(asofInnerJoin).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.ASOF_LEFT_INNER_JOIN, logicalJoin.getJoinType());

        String leftJoin1 = "SELECT t1.a FROM t1 LEFT JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(leftJoin1).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.LEFT_OUTER_JOIN, logicalJoin.getJoinType());

        String leftJoin2 = "SELECT t1.a FROM t1 LEFT OUTER JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(leftJoin2).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.LEFT_OUTER_JOIN, logicalJoin.getJoinType());

        String asofLeftJoin = "SELECT t1.a FROM t1 ASOF JOIN t2 MATCH_CONDITION(t1.dt < t2.dt) ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(asofLeftJoin).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.ASOF_LEFT_OUTER_JOIN, logicalJoin.getJoinType());

        String rightJoin1 = "SELECT t1.a FROM t1 RIGHT JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(rightJoin1).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.RIGHT_OUTER_JOIN, logicalJoin.getJoinType());

        String rightJoin2 = "SELECT t1.a FROM t1 RIGHT OUTER JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(rightJoin2).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.RIGHT_OUTER_JOIN, logicalJoin.getJoinType());

        String leftSemiJoin = "SELECT t1.a FROM t1 LEFT SEMI JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(leftSemiJoin).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.LEFT_SEMI_JOIN, logicalJoin.getJoinType());

        String rightSemiJoin = "SELECT t2.a FROM t1 RIGHT SEMI JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(rightSemiJoin).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.RIGHT_SEMI_JOIN, logicalJoin.getJoinType());

        String leftAntiJoin = "SELECT t1.a FROM t1 LEFT ANTI JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(leftAntiJoin).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.LEFT_ANTI_JOIN, logicalJoin.getJoinType());

        String righAntiJoin = "SELECT t2.a FROM t1 RIGHT ANTI JOIN t2 ON t1.id = t2.id;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(righAntiJoin).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.RIGHT_ANTI_JOIN, logicalJoin.getJoinType());

        String crossJoin = "SELECT t1.a FROM t1 CROSS JOIN t2;";
        logicalPlan = (LogicalPlan) nereidsParser.parseSingle(crossJoin).child(0);
        logicalJoin = (LogicalJoin) logicalPlan.child(0);
        Assertions.assertEquals(JoinType.CROSS_JOIN, logicalJoin.getJoinType());
    }

    @Test
    public void testParseAsofJoinRejectNullSafeEquality() {
        parsePlan("SELECT t1.a FROM t1 ASOF INNER JOIN t2 "
                + "MATCH_CONDITION(t1.dt < t2.dt) ON t1.id <=> t2.id")
                .assertThrowsExactly(ParseException.class)
                .assertMessageContains("ASOF JOIN's ON clause must be one or more EQUAL(=) conjuncts");

        parsePlan("SELECT t1.a FROM t1 ASOF LEFT JOIN t2 "
                + "MATCH_CONDITION(t1.dt < t2.dt) ON t1.id <=> t2.id")
                .assertThrowsExactly(ParseException.class)
                .assertMessageContains("ASOF JOIN's ON clause must be one or more EQUAL(=) conjuncts");
    }

    @Test
    void parseJoinEmptyConditionError() {
        parsePlan("select * from t1 LEFT JOIN t2")
                .assertThrowsExactly(ParseException.class)
                .assertMessageEquals("\n"
                        + "on mustn't be empty except for cross/inner join(line 1, pos 17)\n"
                        + "\n"
                        + "== SQL ==\n"
                        + "select * from t1 LEFT JOIN t2\n"
                        + "-----------------^^^\n");
    }

    @Test
    public void testParseDecimal() {
        String f1 = "SELECT col1 * 0.267081789095306 FROM t";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = (LogicalPlan) nereidsParser.parseSingle(f1).child(0);
        long doubleCount = logicalPlan
                .getExpressions()
                .stream()
                .mapToLong(e -> e.<Set<DecimalLiteral>>collect(DecimalLiteral.class::isInstance).size())
                .sum();
        Assertions.assertEquals(Config.enable_decimal_conversion ? 0 : 1, doubleCount);
    }

    @Test
    public void testDatev1() {
        String dv1 = "SELECT CAST('2023-12-18' AS DATEV1)";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = (LogicalPlan) nereidsParser.parseSingle(dv1).child(0);
        Assertions.assertEquals(DateType.INSTANCE, logicalPlan.getExpressions().get(0).getDataType());
    }

    @Test
    public void testDatetimev1() {
        String dtv1 = "SELECT CAST('2023-12-18' AS DATETIMEV1)";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = (LogicalPlan) nereidsParser.parseSingle(dtv1).child(0);
        Assertions.assertEquals(DateTimeType.INSTANCE, logicalPlan.getExpressions().get(0).getDataType());

        String wrongDtv1 = "SELECT CAST('2023-12-18' AS DATETIMEV1(2))";
        Assertions.assertThrows(AnalysisException.class, () -> nereidsParser.parseSingle(wrongDtv1).child(0));

    }

    @Test
    public void testDecimalv2() {
        String decv2 = "SELECT CAST('1.234' AS decimalv2(10,5))";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = (LogicalPlan) nereidsParser.parseSingle(decv2).child(0);
        Assertions.assertTrue(logicalPlan.getExpressions().get(0).getDataType().isDecimalV2Type());
    }

    @Test
    public void parseSetOperation() {
        String union = "select * from t1 union select * from t2 union all select * from t3";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(union);
        System.out.println(logicalPlan.treeString());

        String union1 = "select * from t1 union (select * from t2 union all select * from t3)";
        LogicalPlan logicalPlan1 = nereidsParser.parseSingle(union1);
        System.out.println(logicalPlan1.treeString());

        String union2 = "(SELECT K1, K2, K3, K4, K5, K6, K7, K8, K9, K10, K11 FROM test WHERE K1 > 0)"
                + " UNION ALL (SELECT 1, 2, 3, 4, 3.14, 'HELLO', 'WORLD', 0.0, 1.1, CAST('1989-03-21' AS DATE), CAST('1989-03-21 13:00:00' AS DATETIME))"
                + " UNION ALL (SELECT K1, K2, K3, K4, K5, K6, K7, K8, K9, K10, K11 FROM baseall WHERE K3 > 0)"
                + " ORDER BY K1, K2, K3, K4";
        LogicalPlan logicalPlan2 = nereidsParser.parseSingle(union2);
        System.out.println(logicalPlan2.treeString());

        String union3 = "select a.k1, a.k2, a.k3, b.k1, b.k2, b.k3 from test a left outer join baseall b"
                + " on a.k1 = b.k1 and a.k2 > b.k2 union (select a.k1, a.k2, a.k3, b.k1, b.k2, b.k3"
                + " from test a right outer join baseall b on a.k1 = b.k1 and a.k2 > b.k2)"
                + " order by isnull(a.k1), 1, 2, 3, 4, 5 limit 65535";
        LogicalPlan logicalPlan3 = nereidsParser.parseSingle(union3);
        System.out.println(logicalPlan3.treeString());
    }

    @Test
    public void testJoinHint() {
        // no hint
        parsePlan("select * from t1 join t2 on t1.keyy=t2.keyy")
                .matches(logicalJoin().when(j -> j.getDistributeHint().distributeType == DistributeType.NONE));

        // valid hint
        parsePlan("select * from t1 join [shuffle] t2 on t1.keyy=t2.keyy")
                .matches(logicalJoin().when(j -> j.getDistributeHint().distributeType == DistributeType.SHUFFLE_RIGHT));

        parsePlan("select * from t1 join [  shuffle ] t2 on t1.keyy=t2.keyy")
                .matches(logicalJoin().when(j -> j.getDistributeHint().distributeType == DistributeType.SHUFFLE_RIGHT));

        parsePlan("select * from t1 join [broadcast] t2 on t1.keyy=t2.keyy")
                .matches(logicalJoin().when(j -> j.getDistributeHint().distributeType == DistributeType.BROADCAST_RIGHT));

        // invalid hint position
        parsePlan("select * from [shuffle] t1 join t2 on t1.keyy=t2.keyy")
                .assertThrowsExactly(SyntaxParseException.class);

        // invalid hint content
        parsePlan("select * from t1 join [bucket] t2 on t1.keyy=t2.keyy")
                .assertThrowsExactly(ParseException.class)
                .assertMessageContains("Invalid join hint: bucket(line 1, pos 22)\n"
                        + "\n"
                        + "== SQL ==\n"
                        + "select * from t1 join [bucket] t2 on t1.keyy=t2.keyy\n"
                        + "----------------------^^^");

        // invalid multiple hints

        parsePlan("select * from t1 join [shuffle,broadcast] t2 on t1.keyy=t2.keyy")
                .assertThrowsExactly(SyntaxParseException.class);
    }

    @Test
    public void testParseCast() {
        String sql = "SELECT CAST(1 AS DECIMAL(20, 6)) FROM t";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = (LogicalPlan) nereidsParser.parseSingle(sql).child(0);
        Cast cast = (Cast) logicalPlan.getExpressions().get(0).child(0);
        if (Config.enable_decimal_conversion) {
            DecimalV3Type decimalV3Type = (DecimalV3Type) cast.getDataType();
            Assertions.assertEquals(20, decimalV3Type.getPrecision());
            Assertions.assertEquals(6, decimalV3Type.getScale());
        } else {
            DecimalV2Type decimalV2Type = (DecimalV2Type) cast.getDataType();
            Assertions.assertEquals(20, decimalV2Type.getPrecision());
            Assertions.assertEquals(6, decimalV2Type.getScale());
        }
    }

    @Test
    void testParseExprDepthWidth() {
        String sql = "SELECT 1+2 = 3 from t";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = (LogicalPlan) nereidsParser.parseSingle(sql).child(0);
        System.out.println(logicalPlan);
        // alias (1 + 2 = 3)
        Assertions.assertEquals(4, logicalPlan.getExpressions().get(0).getDepth());
        Assertions.assertEquals(3, logicalPlan.getExpressions().get(0).getWidth());
    }

    @Test
    public void testParseCollate() {
        String sql = "SELECT * FROM t1 WHERE col COLLATE utf8 = 'test'";
        NereidsParser nereidsParser = new NereidsParser();
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testParseBinaryKeyword() {
        String sql = "SELECT BINARY 'abc' FROM t";
        NereidsParser nereidsParser = new NereidsParser();
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testParseReserveKeyword() {
        // partitions and auto_increment are reserve keywords
        String sql = "SELECT BINARY 'abc' FROM information_schema.partitions order by AUTO_INCREMENT";
        NereidsParser nereidsParser = new NereidsParser();
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testParseStmtType() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "select a from b";
        LogicalPlan plan = nereidsParser.parseSingle(sql);
        Assertions.assertEquals(plan.stmtType(), StmtType.SELECT);

        sql = "use a";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertEquals(plan.stmtType(), StmtType.USE);

        sql = "CREATE TABLE tbl (`id` INT NOT NULL) DISTRIBUTED BY HASH(`id`) BUCKETS 1";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertEquals(plan.stmtType(), StmtType.CREATE);

        sql = "update a set b =1";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertEquals(plan.stmtType(), StmtType.UPDATE);
    }

    @Test
    public void testParseUse() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "use db";
        LogicalPlan logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertEquals(logicalPlan.stmtType(), StmtType.USE);

        sql = "use catalog.db";
        LogicalPlan logicalPlan1 = nereidsParser.parseSingle(sql);
        Assertions.assertEquals(logicalPlan1.stmtType(), StmtType.USE);
    }

    @Test
    public void testSwitch() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "switch catalog";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testParseSet() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "set a as default storage vault";
        nereidsParser.parseSingle(sql);

        sql = "set property a = b";
        nereidsParser.parseSingle(sql);

        sql = "set property for user_a a = b";
        nereidsParser.parseSingle(sql);

        sql = "set global a = 1";
        nereidsParser.parseSingle(sql);

        sql = "set local a = 1";
        nereidsParser.parseSingle(sql);

        sql = "set session a = 1";
        nereidsParser.parseSingle(sql);

        sql = "set session a = default";
        nereidsParser.parseSingle(sql);

        sql = "set a = on";
        nereidsParser.parseSingle(sql);

        sql = "set a = all";
        nereidsParser.parseSingle(sql);

        sql = "set @@a = 10";
        nereidsParser.parseSingle(sql);

        sql = "set char set utf8";
        nereidsParser.parseSingle(sql);

        sql = "set charset utf8";
        nereidsParser.parseSingle(sql);

        sql = "set charset default";
        nereidsParser.parseSingle(sql);

        sql = "set names  = utf8";
        nereidsParser.parseSingle(sql);

        sql = "set local transaction read only";
        nereidsParser.parseSingle(sql);

        sql = "set global transaction isolation level read committed";
        nereidsParser.parseSingle(sql);

        sql = "set global transaction isolation level read committed, read write";
        nereidsParser.parseSingle(sql);

        sql = "set global transaction read write, isolation level repeatable read";
        nereidsParser.parseSingle(sql);

        sql = "set names default collate utf_8_ci";
        nereidsParser.parseSingle(sql);

        sql = "set password for user_a = password('xyz')";
        nereidsParser.parseSingle(sql);

        sql = "set password = 'xyz'";
        nereidsParser.parseSingle(sql);

        sql = "set ldap_admin_password = password('xyz')";
        nereidsParser.parseSingle(sql);

        sql = "set v1 = 1, v2 = 2, v3 = '3'";
        nereidsParser.parseSingle(sql);

        sql = "set @@global.v1 = 1";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testUnset() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "unset local variable a";
        nereidsParser.parseSingle(sql);

        sql = "unset variable a";
        nereidsParser.parseSingle(sql);

        sql = "unset global variable all";
        nereidsParser.parseSingle(sql);

        sql = "unset default storage vault";
        nereidsParser.parseSingle(sql);

        sql = "unset variable all";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testTruncateTable() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "truncate table a";
        nereidsParser.parseSingle(sql);

        sql = "truncate table a partitions (p1, p2, p3)";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testAlterTableExecute() {
        NereidsParser nereidsParser = new NereidsParser();

        // Basic ALTER TABLE EXECUTE with rewrite_data_files action
        String sql = "ALTER TABLE t1 EXECUTE rewrite_data_files(\"target-file-size-bytes\" = \"134217728\")";
        LogicalPlan logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        ExecuteActionCommand cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("rewrite_data_files", cmd.getActionName());
        Assertions.assertEquals("134217728", cmd.getProperties().get("target-file-size-bytes"));

        // ALTER TABLE EXECUTE with expire_snapshots multiple properties
        sql = "ALTER TABLE t1 EXECUTE expire_snapshots(\"older_than\" = \"2024-01-01 00:00:00\", \"retain_last\" = \"5\")";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("expire_snapshots", cmd.getActionName());
        Assertions.assertEquals("2024-01-01 00:00:00", cmd.getProperties().get("older_than"));
        Assertions.assertEquals("5", cmd.getProperties().get("retain_last"));

        // ALTER TABLE EXECUTE with set_current_snapshot using ref parameter
        sql = "ALTER TABLE t1 EXECUTE set_current_snapshot(\"ref\" = \"main\")";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("set_current_snapshot", cmd.getActionName());
        Assertions.assertEquals("main", cmd.getProperties().get("ref"));
        Assertions.assertFalse(cmd.getWhereCondition().isPresent());

        // ALTER TABLE EXECUTE with WHERE clause - simple condition
        sql = "ALTER TABLE t1 EXECUTE rewrite_data_files(\"target-file-size-bytes\" = \"134217728\") WHERE id > 100";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("rewrite_data_files", cmd.getActionName());
        Assertions.assertEquals("134217728", cmd.getProperties().get("target-file-size-bytes"));
        Assertions.assertTrue(cmd.getWhereCondition().isPresent());

        // ALTER TABLE EXECUTE with WHERE clause - complex condition
        sql = "ALTER TABLE t1 EXECUTE expire_snapshots(\"older_than\" = \"2024-01-01 00:00:00\") WHERE partition_col = 'value' AND date_col < '2024-01-01'";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("expire_snapshots", cmd.getActionName());
        Assertions.assertEquals("2024-01-01 00:00:00", cmd.getProperties().get("older_than"));
        Assertions.assertTrue(cmd.getWhereCondition().isPresent());

        // ALTER TABLE EXECUTE with WHERE clause - no properties
        sql = "ALTER TABLE t1 EXECUTE rollback_to_snapshot(\"snapshot_id\" = \"3051729675574597004\") WHERE status = 'active'";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("rollback_to_snapshot", cmd.getActionName());
        Assertions.assertEquals("3051729675574597004", cmd.getProperties().get("snapshot_id"));
        Assertions.assertTrue(cmd.getWhereCondition().isPresent());

        // ALTER TABLE EXECUTE with partition specification - single partition
        sql = "ALTER TABLE t1 EXECUTE rewrite_data_files(\"target-file-size-bytes\" = \"134217728\") PARTITION (p1)";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("rewrite_data_files", cmd.getActionName());
        Assertions.assertEquals("134217728", cmd.getProperties().get("target-file-size-bytes"));
        Assertions.assertTrue(cmd.getPartitionNamesInfo().isPresent());
        Assertions.assertEquals(1, cmd.getPartitionNamesInfo().get().getPartitionNames().size());
        Assertions.assertEquals("p1", cmd.getPartitionNamesInfo().get().getPartitionNames().get(0));
        Assertions.assertFalse(cmd.getPartitionNamesInfo().get().isTemp());

        // ALTER TABLE EXECUTE with partition specification - multiple partitions
        sql = "ALTER TABLE t1 EXECUTE expire_snapshots(\"older_than\" = \"2024-01-01 00:00:00\") PARTITIONS (p1, p2, p3)";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("expire_snapshots", cmd.getActionName());
        Assertions.assertEquals("2024-01-01 00:00:00", cmd.getProperties().get("older_than"));
        Assertions.assertTrue(cmd.getPartitionNamesInfo().isPresent());
        Assertions.assertEquals(3, cmd.getPartitionNamesInfo().get().getPartitionNames().size());
        Assertions.assertFalse(cmd.getPartitionNamesInfo().get().isTemp());

        // ALTER TABLE EXECUTE with temporary partition specification
        sql = "ALTER TABLE t1 EXECUTE rewrite_data_files(\"target-file-size-bytes\" = \"134217728\") TEMPORARY PARTITION (temp_p1)";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("rewrite_data_files", cmd.getActionName());
        Assertions.assertTrue(cmd.getPartitionNamesInfo().isPresent());
        Assertions.assertTrue(cmd.getPartitionNamesInfo().get().isTemp());
        Assertions.assertEquals("temp_p1", cmd.getPartitionNamesInfo().get().getPartitionNames().get(0));

        // ALTER TABLE EXECUTE with partition and WHERE clause
        sql = "ALTER TABLE t1 EXECUTE rewrite_data_files(\"target-file-size-bytes\" = \"134217728\") PARTITION (p1) WHERE id > 100";
        logicalPlan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(ExecuteActionCommand.class, logicalPlan);
        cmd = (ExecuteActionCommand) logicalPlan;
        Assertions.assertEquals("rewrite_data_files", cmd.getActionName());
        Assertions.assertTrue(cmd.getPartitionNamesInfo().isPresent());
        Assertions.assertEquals("p1", cmd.getPartitionNamesInfo().get().getPartitionNames().get(0));
        Assertions.assertTrue(cmd.getWhereCondition().isPresent());
    }

    @Test
    public void testKill() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "kill 1234";
        nereidsParser.parseSingle(sql);

        sql = "kill connection 1234";
        nereidsParser.parseSingle(sql);

        sql = "kill query 1234";
        nereidsParser.parseSingle(sql);

        sql = "kill query '1234'";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testDescribe() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "describe ctl.db.tbl";
        nereidsParser.parseSingle(sql);

        sql = "describe db.tbl partitions(p1)";
        nereidsParser.parseSingle(sql);

        sql = "describe tbl all";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testCreateDatabase() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "create database if not exists a properties('k'='v')";
        nereidsParser.parseSingle(sql);

        sql = "create schema ctl.db";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testCreateCatalog() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "create catalog if not exists ctl";
        nereidsParser.parseSingle(sql);

        sql = "create catalog ctl with resource rsc comment '' properties('k'='v')";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testCreateFunction() {
        NereidsParser nereidsParser = new NereidsParser();
        nereidsParser.parseSingle(
                "create session tables function func_a(int) returns boolean properties('k'='v')");
        nereidsParser.parseSingle("create local aggregate function func_a(int) returns boolean "
                + "intermediate varchar properties('k'='v')");
        nereidsParser.parseSingle("create alias function func_a(int) with parameter(id) as abs(id)");

        Assertions.assertThrows(ParseException.class, () -> nereidsParser.parseSingle(
                "create function func_a(int, ...) returns boolean properties('k'='v')"));
        Assertions.assertThrows(ParseException.class, () -> nereidsParser.parseSingle(
                "create aggregate function func_a(int, ...) returns boolean properties('k'='v')"));
        Assertions.assertThrows(ParseException.class, () -> nereidsParser.parseSingle(
                "create tables function func_a(int, ...) returns boolean properties('k'='v')"));
        Assertions.assertThrows(ParseException.class, () -> nereidsParser.parseSingle(
                "create alias function func_a(int, ...) with parameter(id) as abs(id)"));

        nereidsParser.parseSingle("drop function func_a(int, ...)");
        nereidsParser.parseSingle("show create function func_a(int, ...)");
    }

    @Test
    public void testCreateUser() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "create user a superuser comment 'create user'";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testCreateUserWithRequire() {
        NereidsParser parser = new NereidsParser();
        parser.parseSingle("create user u1 require none");
        parser.parseSingle("create user u2 identified by 'pwd' require san 'DNS:a.example'");
    }

    @Test
    public void testAlterUserWithRequire() {
        NereidsParser parser = new NereidsParser();
        parser.parseSingle("alter user u1 require san 'URI:spiffe://example.org/service'");
        parser.parseSingle("alter user if exists u2 identified by 'pwd' require none");
    }

    @Test
    public void testCreateRepository() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "create repository a with S3 on location 's3://s3-repo' "
                + "properties("
                + "'AWS_ENDPOINT' = 'http://s3.us-east-1.amazonaws.com',"
                + "'AWS_ACCESS_KEY' = 'akk',"
                + "'AWS_SECRET_KEY'='skk',"
                + "'AWS_REGION' = 'us-east-1')";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testCreateRole() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "create role a comment 'create user'";
        nereidsParser.parseSingle(sql);
    }

    @Test
    public void testQualify() {
        NereidsParser nereidsParser = new NereidsParser();

        List<String> sqls = new ArrayList<>();
        sqls.add("select year, country, profit, row_number() over (order by year) as rk from (select * from sales) a where year >= 2000 qualify rk > 1");
        sqls.add("select year, country, profit from (select * from sales) a where year >= 2000 qualify row_number() over (order by year) > 1");
        sqls.add("select year, country, profit from (select * from sales) a where year >= 2000 qualify rank() over (order by year) > 1");
        sqls.add("select year, country, profit from (select * from sales) a where year >= 2000 qualify dense_rank() over (order by year) > 1");

        sqls.add("select country, sum(profit) as total, row_number() over (order by country) as rk from sales where year >= 2000 group by country having sum(profit) > 100 qualify rk = 1");
        sqls.add("select country, sum(profit) as total from sales where year >= 2000 group by country having sum(profit) > 100 qualify row_number() over (order by country) = 1");
        sqls.add("select country, sum(profit) as total from sales where year >= 2000 group by country having sum(profit) > 100 qualify rank() over (order by country) = 1");
        sqls.add("select country, sum(profit) as total from sales where year >= 2000 group by country having sum(profit) > 100 qualify dense_rank() over (order by country) = 1");

        sqls.add("select country, sum(profit) as total, row_number() over (order by country) as rk from sales where year >= 2000 group by country qualify rk = 1");
        sqls.add("select country, sum(profit) as total from sales where year >= 2000 group by country qualify row_number() over (order by country) = 1");
        sqls.add("select country, sum(profit) as total from sales where year >= 2000 group by country qualify rank() over (order by country) = 1");
        sqls.add("select country, sum(profit) as total from sales where year >= 2000 group by country qualify dense_rank() over (order by country) = 1");

        sqls.add("select year, country, product, profit, row_number() over (partition by year, country order by profit desc) as rk from sales where year >= 2000 qualify rk = 1 order by profit");
        sqls.add("select year, country, product, profit from sales where year >= 2000 qualify row_number() over (partition by year, country order by profit desc) = 1 order by profit");
        sqls.add("select year, country, product, profit from sales where year >= 2000 qualify rank() over (partition by year, country order by profit desc) = 1 order by profit");
        sqls.add("select year, country, product, profit from sales where year >= 2000 qualify dense_rank() over (partition by year, country order by profit desc) = 1 order by profit");

        sqls.add("select year, country, profit, row_number() over (partition by year, country order by profit desc) as rk from (select * from sales) a where year >= 2000 having profit > 200 qualify rk = 1");
        sqls.add("select year, country, profit from (select * from sales) a where year >= 2000 having profit > 200 qualify row_number() over (partition by year, country order by profit desc) = 1");
        sqls.add("select year, country, profit from (select * from sales) a where year >= 2000 having profit > 200 qualify rank() over (partition by year, country order by profit desc) = 1");
        sqls.add("select year, country, profit from (select * from sales) a where year >= 2000 having profit > 200 qualify dense_rank() over (partition by year, country order by profit desc) = 1");

        sqls.add("select distinct year, row_number() over (order by year) as rk from sales group by year qualify rk = 1");
        sqls.add("select distinct year from sales group by year qualify row_number() over (order by year) = 1");
        sqls.add("select distinct year from sales group by year qualify rank() over (order by year) = 1");
        sqls.add("select distinct year from sales group by year qualify dense_rank() over (order by year) = 1");

        sqls.add("select year, country, profit from (select year, country, profit from (select year, country, profit, row_number() over (partition by year, country order by profit desc) as rk from (select * from sales) a where year >= 2000 having profit > 200) t where rk = 1) a where year >= 2000 qualify row_number() over (order by profit) = 1");
        sqls.add("select year, country, profit from (select year, country, profit from (select * from sales) a where year >= 2000 having profit > 200 qualify row_number() over (partition by year, country order by profit desc) = 1) a qualify row_number() over (order by profit) = 1");

        for (String sql : sqls) {
            nereidsParser.parseSingle(sql);
        }
    }

    @Test
    void testQueryOrganization() {
        NereidsParser nereidsParser = new NereidsParser();
        // legacy behavior
        GlobalVariable.enable_ansi_query_organization_behavior = false;
        checkQueryTopPlanClass("SELECT 1 ORDER BY 1",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT 1 LIMIT 1",
                nereidsParser, LogicalLimit.class);
        checkQueryTopPlanClass("SELECT 1 UNION ALL SELECT 1 LIMIT 1",
                nereidsParser, LogicalUnion.class);
        checkQueryTopPlanClass("(SELECT 1 UNION ALL SELECT 1) LIMIT 1",
                nereidsParser, LogicalLimit.class);
        checkQueryTopPlanClass("SELECT 1 UNION ALL (SELECT 1 LIMIT 1)",
                nereidsParser, LogicalUnion.class);
        checkQueryTopPlanClass("SELECT 1 ORDER BY 1 UNION ALL SELECT 1 LIMIT 1",
                nereidsParser, LogicalUnion.class);
        checkQueryTopPlanClass("(SELECT 1 ORDER BY 1) UNION ALL (SELECT 1 LIMIT 1)",
                nereidsParser, LogicalUnion.class);
        checkQueryTopPlanClass("(SELECT 1 ORDER BY 1) UNION ALL SELECT 1 LIMIT 1",
                nereidsParser, LogicalUnion.class);

        GlobalVariable.enable_ansi_query_organization_behavior = true;
        checkQueryTopPlanClass("SELECT 1 ORDER BY 1",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT 1 LIMIT 1",
                nereidsParser, LogicalLimit.class);
        checkQueryTopPlanClass("SELECT 1 UNION ALL SELECT 1 LIMIT 1",
                nereidsParser, LogicalLimit.class);
        checkQueryTopPlanClass("(SELECT 1 UNION ALL SELECT 1) LIMIT 1",
                nereidsParser, LogicalLimit.class);
        checkQueryTopPlanClass("SELECT 1 UNION ALL (SELECT 1 LIMIT 1)",
                nereidsParser, LogicalUnion.class);
        checkQueryTopPlanClass("SELECT 1 ORDER BY 1 UNION ALL SELECT 1 LIMIT 1",
                nereidsParser, null);
        checkQueryTopPlanClass("(SELECT 1 ORDER BY 1) UNION ALL (SELECT 1 LIMIT 1)",
                nereidsParser, LogicalUnion.class);
        checkQueryTopPlanClass("(SELECT 1 ORDER BY 1) UNION ALL SELECT 1 LIMIT 1",
                nereidsParser, LogicalLimit.class);
    }

    private void checkQueryTopPlanClass(String sql, NereidsParser parser, Class<?> clazz) {
        if (clazz == null) {
            Assertions.assertThrows(ParseException.class, () -> parser.parseSingle(sql));
        } else {
            LogicalPlan logicalPlan = parser.parseSingle(sql);
            Assertions.assertInstanceOf(clazz, logicalPlan.child(0));
        }
    }

    private UnboundRelation findFirstUnboundRelation(Plan plan) {
        if (plan instanceof UnboundRelation) {
            return (UnboundRelation) plan;
        }
        for (Plan child : plan.children()) {
            UnboundRelation relation = findFirstUnboundRelation(child);
            if (relation != null) {
                return relation;
            }
        }
        return null;
    }

    private void collectUnboundRelations(Plan plan, List<UnboundRelation> relations) {
        if (plan instanceof UnboundRelation) {
            relations.add((UnboundRelation) plan);
        }
        for (Plan child : plan.children()) {
            collectUnboundRelations(child, relations);
        }
    }

    @Test
    public void testBlockSqlAst() {
        String sql = "CREATE ROW POLICY test_policy ON db1.t1 AS RESTRICTIVE TO root USING (k1 = 1)";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(sql);

        Config.block_sql_ast_names = "CreatePolicyCommand";
        StmtExecutor.initBlockSqlAstNames();
        StmtExecutor stmtExecutor = new StmtExecutor(new ConnectContext(), "");
        try {
            stmtExecutor.checkSqlBlocked(logicalPlan.getClass());
            Assertions.fail();
        } catch (Exception ignore) {
            // do nothing
        }

        Config.block_sql_ast_names = "CreateTableCommand, CreatePolicyCommand";
        StmtExecutor.initBlockSqlAstNames();
        try {
            stmtExecutor.checkSqlBlocked(logicalPlan.getClass());
            Assertions.fail();
        } catch (Exception ignore) {
            // do nothing
        }

        Config.block_sql_ast_names = "";
        StmtExecutor.initBlockSqlAstNames();
        try {
            stmtExecutor.checkSqlBlocked(logicalPlan.getClass());
        } catch (Exception ex) {
            Assertions.fail(ex);
        }
    }

    @Test
    public void testExpressionWithOrder() {
        NereidsParser nereidsParser = new NereidsParser();
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a, b DESC",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a DESC, b",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a ASC, b",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a, b ASC",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a ASC, b ASC",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a DESC, b DESC",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a ASC, b DESC",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a DESC, b ASC",
                nereidsParser, LogicalSort.class);

        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a, b DESC WITH ROLLUP",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a DESC, b WITH ROLLUP",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a ASC, b WITH ROLLUP",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a, b ASC WITH ROLLUP",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a ASC, b ASC WITH ROLLUP",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a DESC, b DESC WITH ROLLUP",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a ASC, b DESC WITH ROLLUP",
                nereidsParser, LogicalSort.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a DESC, b ASC WITH ROLLUP",
                nereidsParser, LogicalSort.class);

        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a, b",
                nereidsParser, LogicalAggregate.class);
        checkQueryTopPlanClass("SELECT a, b, sum(c) from test group by a, b WITH ROLLUP",
                nereidsParser, LogicalRepeat.class);
    }

    @Test
    public void testGroupConcat() {
        NereidsParser parser = new NereidsParser();
        List<String> validSql = Lists.newArrayList(
                "SELECT GROUP_CONCAT(ALL 'x', 'y' ORDER BY 'z' ASC, 'a' DESC, 'b')",
                "SELECT GROUP_CONCAT(ALL 'x' ORDER BY 'z' ASC, 'a' DESC, 'b' SEPARATOR 'y')"
        );

        for (String sql : validSql) {
            LogicalPlan logicalPlan = parser.parseSingle(sql);
            Assertions.assertEquals(1, ((UnboundOneRowRelation) logicalPlan.child(0)).getProjects().size(), sql);
            Expression expression = ((UnboundOneRowRelation) logicalPlan.child(0)).getProjects().get(0).child(0);
            Assertions.assertInstanceOf(UnboundFunction.class, expression);
            UnboundFunction unboundFunction = (UnboundFunction) expression;
            Assertions.assertFalse(unboundFunction.isDistinct());
            Assertions.assertEquals(5, unboundFunction.arity());
            Assertions.assertEquals("x", ((StringLikeLiteral) unboundFunction.getArgument(0)).getStringValue());
            Assertions.assertEquals("y", ((StringLikeLiteral) unboundFunction.getArgument(1)).getStringValue());
            Assertions.assertEquals("z", ((StringLikeLiteral) ((OrderExpression) unboundFunction.getArgument(2)).getOrderKey().getExpr()).getStringValue());
            Assertions.assertTrue(((OrderExpression) unboundFunction.getArgument(2)).getOrderKey().isAsc());
            Assertions.assertEquals("a", ((StringLikeLiteral) ((OrderExpression) unboundFunction.getArgument(3)).getOrderKey().getExpr()).getStringValue());
            Assertions.assertFalse(((OrderExpression) unboundFunction.getArgument(3)).getOrderKey().isAsc());
            Assertions.assertEquals("b", ((StringLikeLiteral) ((OrderExpression) unboundFunction.getArgument(4)).getOrderKey().getExpr()).getStringValue());
            Assertions.assertTrue(((OrderExpression) unboundFunction.getArgument(4)).getOrderKey().isAsc());
        }
    }

    @Test
    public void testTrim() {
        NereidsParser parser = new NereidsParser();
        String sql;
        Expression e;
        UnboundFunction unboundFunction;

        sql = "trim('1', '2')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("trim", unboundFunction.getName());
        Assertions.assertEquals("1", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals("2", ((StringLikeLiteral) unboundFunction.child(1)).getStringValue());

        sql = "trim('2' from '1')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("trim", unboundFunction.getName());
        Assertions.assertEquals("1", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals("2", ((StringLikeLiteral) unboundFunction.child(1)).getStringValue());

        sql = "trim(both '2' from '1')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("trim", unboundFunction.getName());
        Assertions.assertEquals("1", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals("2", ((StringLikeLiteral) unboundFunction.child(1)).getStringValue());

        sql = "trim(leading '2' from '1')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("ltrim", unboundFunction.getName());
        Assertions.assertEquals("1", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals("2", ((StringLikeLiteral) unboundFunction.child(1)).getStringValue());

        sql = "trim(trailing '2' from '1')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("rtrim", unboundFunction.getName());
        Assertions.assertEquals("1", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals("2", ((StringLikeLiteral) unboundFunction.child(1)).getStringValue());

        sql = "trim(both from '1')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("trim", unboundFunction.getName());
        Assertions.assertEquals(1, unboundFunction.arity());
        Assertions.assertEquals("1", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());

        sql = "trim(leading from '1')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("ltrim", unboundFunction.getName());
        Assertions.assertEquals(1, unboundFunction.arity());
        Assertions.assertEquals("1", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());

        sql = "trim(trailing from '1')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("rtrim", unboundFunction.getName());
        Assertions.assertEquals(1, unboundFunction.arity());
        Assertions.assertEquals("1", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());

        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("trim(invalid '2' from '1')"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("trim(invalid '2' '1')"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("trim(from '1')"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("trim(both '1')"));
    }

    @Test
    public void testSubstring() {
        NereidsParser parser = new NereidsParser();
        String sql;
        Expression e;
        UnboundFunction unboundFunction;

        sql = "substring('Sakila' FROM -4 FOR 2)";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("substring", unboundFunction.getName());
        Assertions.assertEquals(3, unboundFunction.arity());
        Assertions.assertEquals("Sakila", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals(-4, ((IntegerLikeLiteral) unboundFunction.child(1)).getIntValue());
        Assertions.assertEquals(2, ((IntegerLikeLiteral) unboundFunction.child(2)).getIntValue());

        sql = "substring('Sakila', -5, 3)";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("substring", unboundFunction.getName());
        Assertions.assertEquals(3, unboundFunction.arity());
        Assertions.assertEquals("Sakila", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals(-5, ((IntegerLikeLiteral) unboundFunction.child(1)).getIntValue());
        Assertions.assertEquals(3, ((IntegerLikeLiteral) unboundFunction.child(2)).getIntValue());

        sql = "substring('foobarbar' FROM 4)";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("substring", unboundFunction.getName());
        Assertions.assertEquals(2, unboundFunction.arity());
        Assertions.assertEquals("foobarbar", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals(4, ((IntegerLikeLiteral) unboundFunction.child(1)).getIntValue());

        sql = "substring('Quadratically', 5)";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("substring", unboundFunction.getName());
        Assertions.assertEquals(2, unboundFunction.arity());
        Assertions.assertEquals("Quadratically", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals(5, ((IntegerLikeLiteral) unboundFunction.child(1)).getIntValue());

        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substring('Sakila' for 2)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substring('Sakila' from for)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substring('Sakila' from)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substring(from 1)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substring(for 1)"));
    }

    @Test
    public void testSubstr() {
        NereidsParser parser = new NereidsParser();
        String sql;
        Expression e;
        UnboundFunction unboundFunction;

        sql = "substr('Sakila' FROM -4 FOR 2)";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("substr", unboundFunction.getName());
        Assertions.assertEquals(3, unboundFunction.arity());
        Assertions.assertEquals("Sakila", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals(-4, ((IntegerLikeLiteral) unboundFunction.child(1)).getIntValue());
        Assertions.assertEquals(2, ((IntegerLikeLiteral) unboundFunction.child(2)).getIntValue());

        sql = "substr('Sakila', -5, 3)";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("substr", unboundFunction.getName());
        Assertions.assertEquals(3, unboundFunction.arity());
        Assertions.assertEquals("Sakila", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals(-5, ((IntegerLikeLiteral) unboundFunction.child(1)).getIntValue());
        Assertions.assertEquals(3, ((IntegerLikeLiteral) unboundFunction.child(2)).getIntValue());

        sql = "substr('foobarbar' FROM 4)";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("substr", unboundFunction.getName());
        Assertions.assertEquals(2, unboundFunction.arity());
        Assertions.assertEquals("foobarbar", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals(4, ((IntegerLikeLiteral) unboundFunction.child(1)).getIntValue());

        sql = "substr('Quadratically', 5)";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("substr", unboundFunction.getName());
        Assertions.assertEquals(2, unboundFunction.arity());
        Assertions.assertEquals("Quadratically", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals(5, ((IntegerLikeLiteral) unboundFunction.child(1)).getIntValue());

        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substr('Sakila' for 2)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substr('Sakila' from for)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substr('Sakila' from)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substr(from 1)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("substr(for 1)"));
    }

    @Test
    public void testPositon() {
        NereidsParser parser = new NereidsParser();
        String sql;
        Expression e;
        UnboundFunction unboundFunction;

        sql = "position('bar' in 'foobarbar')";
        e = parser.parseExpression(sql);
        Assertions.assertInstanceOf(UnboundFunction.class, e);
        unboundFunction = (UnboundFunction) e;
        Assertions.assertEquals("position", unboundFunction.getName());
        Assertions.assertEquals(2, unboundFunction.arity());
        Assertions.assertEquals("bar", ((StringLikeLiteral) unboundFunction.child(0)).getStringValue());
        Assertions.assertEquals("foobarbar", ((StringLikeLiteral) unboundFunction.child(1)).getStringValue());

        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("position('bar' in)"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("position(in 'foobarbar')"));
        Assertions.assertThrowsExactly(SyntaxParseException.class, () -> parser.parseExpression("position(in)"));
    }

    @Test
    public void testNoBackSlashEscapes() {
        testNoBackSlashEscapes("''", "", "");
        testNoBackSlashEscapes("\"\"", "", "");

        testNoBackSlashEscapes("''''", "'", "'");
        testNoBackSlashEscapes("\"\"\"\"", "\"", "\"");

        testNoBackSlashEscapes("\"\\\\n\"", "\\\\n", "\\n");
        testNoBackSlashEscapes("\"\\t\"", "\\t", "\t");

        testNoBackSlashEscapes("'\\'''", "\\'", null);
        testNoBackSlashEscapes("'\\''", null, "'");
        testNoBackSlashEscapes("'\\\\''", null, null);

        testNoBackSlashEscapes("'\\\"\"'", "\\\"\"", "\"\"");
        testNoBackSlashEscapes("'\\\"'", "\\\"", "\"");
        testNoBackSlashEscapes("'\\\\\"'", "\\\\\"", "\\\"");

        testNoBackSlashEscapes("\"\\''\"", "\\''", "''");
        testNoBackSlashEscapes("\"\\'\"", "\\'", "'");
        testNoBackSlashEscapes("\"\\\\'\"", "\\\\'", "\\'");

        testNoBackSlashEscapes("\"\\\"\"\"", "\\\"", null);
        testNoBackSlashEscapes("\"\\\"\"", null, "\"");
        testNoBackSlashEscapes("\"\\\\\"\"", null, null);
    }

    private void testNoBackSlashEscapes(String sql, String onResult, String offResult) {
        NereidsParser nereidsParser = new NereidsParser();

        // test on
        try (MockedStatic<SqlModeHelper> helperMockedStatic = Mockito.mockStatic(SqlModeHelper.class)) {
            helperMockedStatic.when(SqlModeHelper::hasNoBackSlashEscapes).thenReturn(true);
            if (onResult == null) {
                Assertions.assertThrowsExactly(SyntaxParseException.class, () -> nereidsParser.parseExpression(sql),
                        "should failed when NO_BACKSLASH_ESCAPES = 1: " + sql);
            } else {
                Assertions.assertEquals(onResult,
                        ((StringLikeLiteral) nereidsParser.parseExpression(sql)).getStringValue());
            }
        }

        // test off
        try (MockedStatic<SqlModeHelper> helperMockedStatic = Mockito.mockStatic(SqlModeHelper.class)) {
            helperMockedStatic.when(SqlModeHelper::hasNoBackSlashEscapes).thenReturn(false);
            if (offResult == null) {
                Assertions.assertThrowsExactly(SyntaxParseException.class, () -> nereidsParser.parseExpression(sql),
                        "should failed when NO_BACKSLASH_ESCAPES = 0: " + sql);
            } else {
                Assertions.assertEquals(offResult,
                        ((StringLikeLiteral) nereidsParser.parseExpression(sql)).getStringValue());
            }
        }
    }

    @Test
    public void testComment() {
        NereidsParser parser = new NereidsParser();

        List<String> validComments = Lists.newArrayList(
                "SELECT 1 as a /* this is comment */, 1",
                "SELECT 1 as a /* this is comment /* */ */, 1",
                "SELECT 1 as a /* this is comment /* */, 1",
                "SELECT 1 as a /* this is comment -- */, 1",
                "SELECT 1 as a -- this is comment\n, 1",
                "SELECT 1 as a, 1 -- this is comment\\n, 1"
        );

        for (String sql : validComments) {
            LogicalPlan logicalPlan = parser.parseSingle(sql);
            Assertions.assertEquals(2, ((UnboundOneRowRelation) logicalPlan.child(0)).getProjects().size(), sql);
        }

        List<String> invalidComments = Lists.newArrayList(
                "SELECT 1 as a /* this is comment */*/, 1",
                "SELECT 1 as a /* this is comment, 1"
        );

        for (String sql : invalidComments) {
            Assertions.assertThrows(ParseException.class, () -> parser.parseSingle(sql), sql);
        }
    }

    @Test
    public void testLambdaSelect() {
        parsePlan("SELECT  x -> x + 1")
                .assertThrowsExactly(SyntaxParseException.class)
                .assertMessageContains("mismatched input '->' expecting {<EOF>, ';'}");
    }

    @Test
    public void testLambdaGroupBy() {
        parsePlan("SELECT 1 from ( select 2 ) t group by x -> x + 1")
                .assertThrowsExactly(SyntaxParseException.class)
                .assertMessageContains("mismatched input '->' expecting {<EOF>, ';'}");
    }

    @Test
    public void testLambdaSort() {
        parsePlan("SELECT 1 from ( select 2 ) t order by x -> x + 1")
                .assertThrowsExactly(SyntaxParseException.class)
                .assertMessageContains("mismatched input '->' expecting {<EOF>, ';'}");
    }

    @Test
    public void testLambdaHaving() {
        parsePlan("SELECT 1 from ( select 2 ) t having x -> x + 1")
                .assertThrowsExactly(SyntaxParseException.class)
                .assertMessageContains("mismatched input '->' expecting {<EOF>, ';'}");
    }

    @Test
    public void testLambdaJoin() {
        parsePlan("SELECT 1 from ( select 2 as a1 ) t1 join ( select 2 as a2 ) as t2 on x -> x + 1 = t1.a1")
                .assertThrowsExactly(SyntaxParseException.class)
                .assertMessageContains("mismatched input '->' expecting {<EOF>, ';'}");
    }

    @Test
    public void testCtasWithoutAs() {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE TABLE t1 SELECT * FROM t2";
        LogicalPlan logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(CreateTableCommand.class, logicalPlan);
        CreateTableCommand createTableCommand = (CreateTableCommand) logicalPlan;
        Assertions.assertTrue(createTableCommand.getCtasQuery().isPresent());
    }

    @Test
    public void testCreateIndexUsingBloomFilter() {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE INDEX idx_content ON docs(content) USING BLOOMFILTER";
        Plan plan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(AlterTableCommand.class, plan);
        AlterTableCommand alterTableCommand = (AlterTableCommand) plan;
        Assertions.assertEquals(1, alterTableCommand.getOps().size());
        Assertions.assertInstanceOf(CreateIndexOp.class, alterTableCommand.getOps().get(0));
        CreateIndexOp createIndexOp = (CreateIndexOp) alterTableCommand.getOps().get(0);
        IndexDefinition indexDefinition = createIndexOp.getIndexDef();
        Assertions.assertEquals("idx_content", indexDefinition.getIndexName());
        Assertions.assertEquals(Lists.newArrayList("content"), indexDefinition.getColumnNames());
        Assertions.assertEquals(IndexType.BLOOMFILTER, indexDefinition.getIndexType());
        Assertions.assertEquals("docs", createIndexOp.getTableName().getTbl());
    }

    @Test
    public void testCreateIndexUsingBloomFilterWithPropertiesThrows() {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE INDEX idx_content ON docs(content) USING BLOOMFILTER "
                + "PROPERTIES (\"bloom_filter_fpp\" = \"0.05\")";
        Plan plan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(AlterTableCommand.class, plan);
        AlterTableCommand alterTableCommand = (AlterTableCommand) plan;
        Assertions.assertEquals(1, alterTableCommand.getOps().size());
        Assertions.assertInstanceOf(CreateIndexOp.class, alterTableCommand.getOps().get(0));
        CreateIndexOp createIndexOp = (CreateIndexOp) alterTableCommand.getOps().get(0);
        IndexDefinition indexDefinition = createIndexOp.getIndexDef();
        Assertions.assertDoesNotThrow(indexDefinition::validate);
        Assertions.assertEquals("0.05", indexDefinition.getProperties().get("bloom_filter_fpp"));
    }

    private static CreateIndexOp parseCreateIndexOp(String sql) {
        Plan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertInstanceOf(AlterTableCommand.class, plan);
        List<AlterTableOp> ops = ((AlterTableCommand) plan).getOps();
        Assertions.assertEquals(1, ops.size());
        Assertions.assertInstanceOf(CreateIndexOp.class, ops.get(0));
        return (CreateIndexOp) ops.get(0);
    }

    @Test
    public void testAddIndexBuildMode() {
        String sql = "ALTER TABLE docs ADD INDEX idx_content (content) USING INVERTED "
                + "PROPERTIES (\"parser\" = \"english\") COMMENT 'full text'";
        Assertions.assertEquals(Optional.empty(), parseCreateIndexOp(sql).getBuildMode());
        Assertions.assertEquals(Optional.of(BuildMode.DEFERRED),
                parseCreateIndexOp(sql + " BUILD DEFERRED").getBuildMode());
        Assertions.assertEquals(Optional.of(BuildMode.IMMEDIATE),
                parseCreateIndexOp(sql + " BUILD IMMEDIATE").getBuildMode());

        String twoIndexes = "ALTER TABLE docs ADD INDEX idx_a (a) USING INVERTED BUILD DEFERRED,"
                + " ADD INDEX idx_b (b) USING INVERTED BUILD IMMEDIATE";
        List<AlterTableOp> ops = ((AlterTableCommand) new NereidsParser().parseSingle(twoIndexes)).getOps();
        Assertions.assertEquals(Optional.of(BuildMode.DEFERRED), ((CreateIndexOp) ops.get(0)).getBuildMode());
        Assertions.assertEquals(Optional.of(BuildMode.IMMEDIATE), ((CreateIndexOp) ops.get(1)).getBuildMode());
    }

    @Test
    public void testCreateIndexBuildMode() {
        String sql = "CREATE INDEX idx_content ON docs (content) USING NGRAM_BF "
                + "PROPERTIES (\"gram_size\" = \"3\", \"bf_size\" = \"256\") COMMENT 'ngram'";
        Assertions.assertEquals(Optional.empty(), parseCreateIndexOp(sql).getBuildMode());
        Assertions.assertEquals(Optional.of(BuildMode.DEFERRED),
                parseCreateIndexOp(sql + " BUILD DEFERRED").getBuildMode());
        Assertions.assertEquals(Optional.of(BuildMode.IMMEDIATE),
                parseCreateIndexOp(sql + " BUILD IMMEDIATE").getBuildMode());
    }

    @Test
    public void testIndexBuildModeToSqlRoundTrip() {
        CreateIndexOp addIndex = parseCreateIndexOp(
                "ALTER TABLE docs ADD INDEX idx_content (content) USING INVERTED BUILD DEFERRED");
        Assertions.assertTrue(addIndex.toSql().endsWith(" BUILD DEFERRED"), addIndex.toSql());
        Assertions.assertEquals(Optional.of(BuildMode.DEFERRED),
                parseCreateIndexOp("ALTER TABLE docs ADD " + addIndex.toSql()).getBuildMode());

        CreateIndexOp createIndex = parseCreateIndexOp(
                "CREATE INDEX idx_content ON docs (content) USING INVERTED BUILD IMMEDIATE");
        Assertions.assertTrue(createIndex.toSql().endsWith(" BUILD IMMEDIATE"), createIndex.toSql());
        Assertions.assertEquals(Optional.of(BuildMode.IMMEDIATE),
                parseCreateIndexOp(createIndex.toSql()).getBuildMode());

        CreateIndexOp noClause = parseCreateIndexOp("CREATE INDEX idx_content ON docs (content) USING INVERTED");
        Assertions.assertFalse(noClause.toSql().contains("BUILD"), noClause.toSql());
    }

    @Test
    public void testCreateTableIndexRejectsBuildMode() {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE TABLE docs (id BIGINT, content TEXT, "
                + "INDEX idx_content (content) USING INVERTED BUILD DEFERRED"
                + ") DISTRIBUTED BY HASH(id) BUCKETS 1";
        Assertions.assertThrows(ParseException.class, () -> parser.parseSingle(sql));
    }

    @Test
    public void testCreateTableInlineBloomFilterIndex() throws Exception {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE TABLE docs ("
                + "id BIGINT, "
                + "content TEXT, "
                + "INDEX idx_content (content) USING BLOOMFILTER COMMENT \"this is a simple bloomfilter index\""
                + ") DISTRIBUTED BY HASH(id) BUCKETS 1";
        Plan plan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(CreateTableCommand.class, plan);
        CreateTableInfo createTableInfo = ((CreateTableCommand) plan).getCreateTableInfo();
        Field indexesField = CreateTableInfo.class.getDeclaredField("indexes");
        indexesField.setAccessible(true);
        List<IndexDefinition> indexDefinitions = (List<IndexDefinition>) indexesField.get(createTableInfo);
        Assertions.assertEquals(1, indexDefinitions.size());
        IndexDefinition indexDefinition = indexDefinitions.get(0);
        Assertions.assertEquals("idx_content", indexDefinition.getIndexName());
        Assertions.assertEquals(Lists.newArrayList("content"), indexDefinition.getColumnNames());
        Assertions.assertEquals(IndexType.BLOOMFILTER, indexDefinition.getIndexType());
        Assertions.assertEquals("this is a simple bloomfilter index", indexDefinition.getComment());
    }

    @Test
    public void testCreateTableInlineBloomFilterIndexWithFppProperty() throws Exception {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE TABLE docs ("
                + "id BIGINT, "
                + "content TEXT, "
                + "INDEX idx_content (content) USING BLOOMFILTER "
                + "PROPERTIES (\"bloom_filter_fpp\" = \"0.05\")"
                + ") DISTRIBUTED BY HASH(id) BUCKETS 1";
        Plan plan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(CreateTableCommand.class, plan);
        CreateTableInfo createTableInfo = ((CreateTableCommand) plan).getCreateTableInfo();
        Field indexesField = CreateTableInfo.class.getDeclaredField("indexes");
        indexesField.setAccessible(true);
        List<IndexDefinition> indexDefinitions = (List<IndexDefinition>) indexesField.get(createTableInfo);
        Assertions.assertEquals(1, indexDefinitions.size());
        Assertions.assertDoesNotThrow(() -> indexDefinitions.get(0).validate());
        Assertions.assertEquals("0.05", indexDefinitions.get(0).getProperties().get("bloom_filter_fpp"));
    }

    @Test
    public void testCreateTableVariantNestedGroupPropertyIsAccepted() {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE TABLE t_variant_ng (k1 INT, v VARIANT<PROPERTIES("
                + "\"variant_enable_nested_group\" = \"true\")>) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1";
        LogicalPlan logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(CreateTableCommand.class, logicalPlan);
        CreateTableCommand createTableCommand = (CreateTableCommand) logicalPlan;
        org.apache.doris.nereids.types.VariantType variantType =
                (org.apache.doris.nereids.types.VariantType) createTableCommand.getCreateTableInfo()
                        .getColumnDefinitions().get(1).getType();
        Assertions.assertTrue(variantType.getEnableNestedGroup());
    }

    @Test
    public void testVariantPropertyCombinations() {
        // The combinations BE VariantCompactionSchemaMatrixTest covers parse, except typed paths to sparse, which is
        // internal now: the property is refused whatever its value. The conflicting ones do not.
        NereidsParser parser = new NereidsParser();
        List<String> allowed = new ArrayList<>();
        for (String template : new String[] {"", "'t':INT, "}) {
            String head = "variant<" + template + "PROPERTIES(";
            for (int count : new int[] {0, 3, 100}) {
                for (int shards : new int[] {0, 2}) {
                    for (int minRows : new int[] {0, 10, 100}) {
                        allowed.add(head + "\"variant_max_subcolumns_count\" = \"" + count
                                + "\", \"variant_doc_hash_shard_count\" = \"" + shards
                                + "\", \"variant_doc_materialization_min_rows\" = \"" + minRows + "\")>");
                    }
                }
            }
            for (int count : new int[] {0, 3}) {
                for (int minRows : new int[] {0, 100}) {
                    for (int shards : new int[] {1, 2}) {
                        allowed.add(head + "\"variant_enable_doc_mode\" = \"true\", "
                                + "\"variant_max_subcolumns_count\" = \"" + count
                                + "\", \"variant_doc_materialization_min_rows\" = \"" + minRows
                                + "\", \"variant_doc_hash_shard_count\" = \"" + shards + "\")>");
                    }
                }
            }
            allowed.add(head + "\"variant_enable_nested_group\" = \"true\", "
                    + "\"variant_max_subcolumns_count\" = \"0\")>");
            // legacy properties of older versions are accepted and ignored, with and without doc mode
            allowed.add(head + "\"variant_enable_doc_mode\" = \"true\", \"variant_sparse_hash_shard_count\" = \"8\")>");
            allowed.add(head + "\"variant_sparse_hash_shard_count\" = \"8\")>");
            allowed.add(head + "\"variant_enable_typed_paths_to_sparse\" = \"true\")>");
            allowed.add(head + "\"variant_enable_typed_paths_to_sparse\" = \"false\")>");
            allowed.add(head + "\"variant_enable_doc_mode\" = \"true\", \"variant_enable_typed_paths_to_sparse\" = \"false\")>");
        }
        for (String type : allowed) {
            Assertions.assertDoesNotThrow(() -> parser.parseDataType(type), type);
        }
        NotSupportedException badTypedSparse = Assertions.assertThrows(NotSupportedException.class,
                () -> parser.parseDataType(
                        "variant<PROPERTIES(\"variant_enable_typed_paths_to_sparse\" = \"invalid\")>"));
        Assertions.assertTrue(
                badTypedSparse.getMessage().contains(
                        "variant_enable_typed_paths_to_sparse must be `true` or `false`"),
                badTypedSparse.getMessage());
        String doc = "\"variant_enable_doc_mode\" = \"true\"";
        String[] rejected = {
                "variant<PROPERTIES(" + doc + ", \"variant_max_sparse_column_statistics_size\" = \"100\")>",
                "variant<PROPERTIES(" + doc + ", \"variant_enable_nested_group\" = \"true\")>",
                "variant<PROPERTIES(\"variant_enable_nested_group\" = \"true\", "
                        + "\"variant_max_subcolumns_count\" = \"3\")>",
                "variant<PROPERTIES(\"variant_sparse_hash_shard_count\" = \"2000\")>",
                "variant<PROPERTIES(\"variant_subcolumn_extraction_min_rows\" = \"2\")>"};
        for (String type : rejected) {
            Assertions.assertThrows(Exception.class, () -> parser.parseDataType(type), type);
        }
    }

    @Test
    public void testVariantDocModeIsASeparateSwitch() {
        // the property sets of the VARIANT tuning examples, with doc mode stated on or off
        NereidsParser parser = new NereidsParser();
        org.apache.doris.nereids.types.VariantType deferred = (org.apache.doris.nereids.types.VariantType)
                parser.parseDataType("variant<PROPERTIES(\"variant_max_subcolumns_count\" = \"128\", "
                        + "\"variant_doc_materialization_min_rows\" = \"1000\", "
                        + "\"variant_enable_doc_mode\" = \"false\")>");
        Assertions.assertEquals(128, deferred.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(1000L, deferred.getvariantDocMaterializationMinRows());
        Assertions.assertFalse(deferred.getEnableVariantDocMode());

        org.apache.doris.nereids.types.VariantType documents = (org.apache.doris.nereids.types.VariantType)
                parser.parseDataType("variant<PROPERTIES(\"variant_max_subcolumns_count\" = \"2\", "
                        + "\"variant_doc_materialization_min_rows\" = \"0\", "
                        + "\"variant_enable_doc_mode\" = \"true\")>");
        Assertions.assertEquals(2, documents.getVariantMaxSubcolumnsCount());
        Assertions.assertTrue(documents.getEnableVariantDocMode());
        Assertions.assertEquals(TVariantSerializeType.V2, documents.getVariantSerializeType());
        Assertions.assertTrue(documents.toSql().contains("\"variant_max_subcolumns_count\" = \"2\""),
                documents.toSql());

        // one shard count, stored in the field of the mode; the sparse shard count of older versions is ignored
        for (boolean docMode : new boolean[] {true, false}) {
            org.apache.doris.nereids.types.VariantType sharded = (org.apache.doris.nereids.types.VariantType)
                    parser.parseDataType("variant<PROPERTIES(\"variant_enable_doc_mode\" = \"" + docMode
                            + "\", \"variant_doc_hash_shard_count\" = \"4\", "
                            + "\"variant_sparse_hash_shard_count\" = \"8\")>");
            Assertions.assertEquals(docMode ? 0 : 4, sharded.getVariantSparseHashShardCount());
            Assertions.assertEquals(docMode ? 4 : 0, sharded.getVariantDocShardCount());
            Assertions.assertTrue(sharded.toSql().contains("\"variant_doc_hash_shard_count\" = \"4\""),
                    sharded.toSql());
            Assertions.assertFalse(sharded.toSql().contains("variant_sparse_hash_shard_count"), sharded.toSql());
        }
    }

    @Test
    public void testVariantDdlOfReleasedVersions() {
        // What released versions print in SHOW CREATE TABLE. With doc mode it parses and keeps its shard count.
        NereidsParser parser = new NereidsParser();
        org.apache.doris.nereids.types.VariantType documents = (org.apache.doris.nereids.types.VariantType)
                parser.parseDataType("variant<PROPERTIES (\"variant_enable_doc_mode\" = \"true\","
                        + "\"variant_doc_materialization_min_rows\" = \"100\","
                        + "\"variant_doc_hash_shard_count\" = \"64\")>");
        Assertions.assertTrue(documents.getEnableVariantDocMode());
        Assertions.assertEquals(100L, documents.getvariantDocMaterializationMinRows());
        Assertions.assertEquals(64, documents.getVariantDocShardCount());
        Assertions.assertTrue(documents.toSql().contains("\"variant_doc_hash_shard_count\" = \"64\""),
                documents.toSql());
        Assertions.assertTrue(documents.toSql().contains("\"variant_doc_materialization_min_rows\" = \"100\""),
                documents.toSql());

        // without doc mode older versions printed variant_enable_typed_paths_to_sparse and
        // variant_sparse_hash_shard_count: both are accepted and ignored so legacy DDL still parses
        org.apache.doris.nereids.types.VariantType legacy = (org.apache.doris.nereids.types.VariantType)
                parser.parseDataType(
                        "variant<PROPERTIES (\"variant_max_subcolumns_count\" = \"2048\","
                                + "\"variant_enable_typed_paths_to_sparse\" = \"false\","
                                + "\"variant_max_sparse_column_statistics_size\" = \"10000\","
                                + "\"variant_sparse_hash_shard_count\" = \"4\")>");
        Assertions.assertEquals(2048, legacy.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(0, legacy.getVariantSparseHashShardCount());
        Assertions.assertFalse(legacy.toSql().contains("variant_enable_typed_paths_to_sparse"), legacy.toSql());
    }

    @Test
    public void testVariantSerializeTypeIsInternal() {
        NereidsParser parser = new NereidsParser();
        List<ColumnDefinition> columns = ((CreateTableCommand) parser.parseSingle("CREATE TABLE t_variant_st "
                + "(k1 INT, v VARIANT) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1")).getCreateTableInfo().getColumnDefinitions();
        Assertions.assertEquals(TVariantSerializeType.V2,
                ((org.apache.doris.nereids.types.VariantType) columns.get(1).getType()).getVariantSerializeType());

        AlterTableCommand alter = (AlterTableCommand) parser.parseSingle("ALTER TABLE t ADD COLUMN v VARIANT");
        Assertions.assertEquals(TVariantSerializeType.V2, ((org.apache.doris.nereids.types.VariantType)
                ((AddColumnOp) alter.getOps().get(0)).getColumnDef().getType()).getVariantSerializeType());

        NotSupportedException exception = Assertions.assertThrowsExactly(NotSupportedException.class,
                () -> parser.parseSingle("CREATE TABLE t_variant_st (k1 INT, v VARIANT<PROPERTIES("
                        + "\"variant_serialize_type\" = \"v1\")>) DISTRIBUTED BY HASH(k1) BUCKETS 1"));
        Assertions.assertTrue(exception.getMessage().contains("only support for"), exception.getMessage());
    }

    @Test
    public void testCreateTableVariantNestedGroupPropertyConflictsWithDocMode() {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE TABLE t_variant_ng (k1 INT, v VARIANT<PROPERTIES("
                + "\"variant_enable_nested_group\" = \"true\", "
                + "\"variant_enable_doc_mode\" = \"true\")>) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1";
        NotSupportedException exception =
                Assertions.assertThrowsExactly(NotSupportedException.class, () -> parser.parseSingle(sql));
        Assertions.assertTrue(exception.getMessage()
                .contains("variant_enable_nested_group and variant_enable_doc_mode cannot both be true"));
    }

    @Test
    public void testCreateTableVariantSessionDefaultsOnlyWithDebugPoints() {
        SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        boolean docMode = sessionVariable.defaultVariantEnableDocMode;
        int count = sessionVariable.defaultVariantMaxSubcolumnsCount;
        String sql = "CREATE TABLE t_variant (k1 INT, v VARIANT<'a':INT>, n VARIANT) DISTRIBUTED BY HASH(k1) BUCKETS 1";
        try {
            sessionVariable.defaultVariantEnableDocMode = false;
            sessionVariable.defaultVariantMaxSubcolumnsCount = 7;
            Config.enable_debug_points = false;
            // Without debug points a VARIANT column takes the built-in values, whatever the session holds.
            List<ColumnDefinition> columns = ((CreateTableCommand) new NereidsParser().parseSingle(sql))
                    .getCreateTableInfo().getColumnDefinitions();
            for (int i = 1; i < 3; i++) {
                org.apache.doris.nereids.types.VariantType type =
                        (org.apache.doris.nereids.types.VariantType) columns.get(i).getType();
                Assertions.assertFalse(type.getEnableVariantDocMode());
                Assertions.assertEquals(new SessionVariable().defaultVariantMaxSubcolumnsCount,
                        type.getVariantMaxSubcolumnsCount());
            }
            sessionVariable.defaultVariantEnableDocMode = true;
            columns = ((CreateTableCommand) new NereidsParser().parseSingle(sql))
                    .getCreateTableInfo().getColumnDefinitions();
            Assertions.assertFalse(((org.apache.doris.nereids.types.VariantType) columns.get(2).getType())
                    .getEnableVariantDocMode());

            // The tests run with debug points enabled and use the session variables.
            Config.enable_debug_points = true;
            columns = ((CreateTableCommand) new NereidsParser().parseSingle(sql))
                    .getCreateTableInfo().getColumnDefinitions();
            Assertions.assertTrue(((org.apache.doris.nereids.types.VariantType) columns.get(2).getType())
                    .getEnableVariantDocMode());
            sessionVariable.defaultVariantEnableDocMode = false;
            columns = ((CreateTableCommand) new NereidsParser().parseSingle(sql))
                    .getCreateTableInfo().getColumnDefinitions();
            Assertions.assertEquals(7, ((org.apache.doris.nereids.types.VariantType) columns.get(2).getType())
                    .getVariantMaxSubcolumnsCount());
        } finally {
            Config.enable_debug_points = originalEnableDebugPoints;
            sessionVariable.defaultVariantEnableDocMode = docMode;
            sessionVariable.defaultVariantMaxSubcolumnsCount = count;
        }
    }

    @Test
    public void testCreateViewWithoutAs() {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE VIEW t1 SELECT * FROM t2";
        LogicalPlan logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(CreateViewCommand.class, logicalPlan);
    }

    @Test
    public void testCreateMvWithoutAs() {
        NereidsParser parser = new NereidsParser();
        String sql = "CREATE MATERIALIZED VIEW t1 SELECT * FROM t2";
        LogicalPlan logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(CreateMaterializedViewCommand.class, logicalPlan);
    }

    @Test
    public void testCreateSyncMvIfNotExists() {
        NereidsParser parser = new NereidsParser();
        LogicalPlan logicalPlan = parser.parseSingle(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS mv1 SELECT k1 FROM t2");
        CreateMaterializedViewCommand command = Assertions.assertInstanceOf(
                CreateMaterializedViewCommand.class, logicalPlan);
        Assertions.assertTrue(command.isIfNotExists());

        LogicalPlan withoutClause = parser.parseSingle("CREATE MATERIALIZED VIEW mv1 SELECT k1 FROM t2");
        CreateMaterializedViewCommand withoutClauseCommand = Assertions.assertInstanceOf(
                CreateMaterializedViewCommand.class, withoutClause);
        Assertions.assertFalse(withoutClauseCommand.isIfNotExists());
    }

    @Test
    public void testDropTemporaryTable() throws Exception {
        NereidsParser parser = new NereidsParser();
        Map<String, Boolean> mustTemporaryResult = ImmutableMap.of(
                "DROP TEMPORARY TABLE t1", true,
                "DROP TABLE t1", false);
        for (Map.Entry<String, Boolean> entry : mustTemporaryResult.entrySet()) {
            LogicalPlan logicalPlan = parser.parseSingle(entry.getKey());
            Assertions.assertInstanceOf(DropTableCommand.class, logicalPlan);
            DropTableCommand dropTableCommand = (DropTableCommand) logicalPlan;
            Field mustTemporary = DropTableCommand.class.getDeclaredField("mustTemporary");
            mustTemporary.setAccessible(true);
            Object value = mustTemporary.get(dropTableCommand);
            Assertions.assertEquals(entry.getValue(), (boolean) value);
        }
    }

    @Test
    public void testAdminRotateTdeRootKey() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "admin rotate tde root key";
        nereidsParser.parseSingle(sql);

        sql = "admin rotate tde root key properties(\"k\" = \"v\")";
        nereidsParser.parseSingle(sql);

        sql = "admin rotate tde root key properties(\"k0\" = \"v0\", \"k1\" = \"v1\")";
        nereidsParser.parseSingle(sql);

        parsePlan("admin rotate tde root key properties()")
                .assertThrowsExactly(SyntaxParseException.class)
                .assertMessageContains("mismatched input ')' expecting");
    }

    @Test
    public void testWarmUpSelect() {
        ConnectContext ctx = ConnectContext.get();
        ctx.getSessionVariable().setEnableFileCache(true);
        ctx.getSessionVariable().setDisableFileCache(false);
        NereidsParser nereidsParser = new NereidsParser();

        // Test basic warm up select statement
        String warmUpSql = "WARM UP SELECT * FROM test_table";
        LogicalPlan logicalPlan = nereidsParser.parseSingle(warmUpSql);
        Assertions.assertNotNull(logicalPlan);
        Assertions.assertEquals(StmtType.INSERT, logicalPlan.stmtType());

        // Test warm up select with where clause
        String warmUpSqlWithWhere = "WARM UP SELECT id, name FROM test_table WHERE id > 10";
        LogicalPlan logicalPlanWithWhere = nereidsParser.parseSingle(warmUpSqlWithWhere);
        Assertions.assertNotNull(logicalPlanWithWhere);
        Assertions.assertEquals(StmtType.INSERT, logicalPlanWithWhere.stmtType());

        // Negative cases: LIMIT, JOIN, UNION, AGGREGATE not allowed
        Assertions.assertThrows(ParseException.class,
                () -> nereidsParser.parseSingle("WARM UP SELECT * FROM test_table LIMIT 100"));
        Assertions.assertThrows(ParseException.class,
                () -> nereidsParser.parseSingle("WARM UP SELECT * FROM t1 JOIN t2 ON t1.id = t2.id"));
        Assertions.assertThrows(ParseException.class,
                () -> nereidsParser.parseSingle("WARM UP SELECT * FROM t1 UNION SELECT * FROM t2"));
        Assertions.assertThrows(ParseException.class,
                () -> nereidsParser.parseSingle("WARM UP SELECT id, COUNT(*) FROM test_table GROUP BY id"));
        Assertions.assertThrows(ParseException.class,
                () -> nereidsParser.parseSingle("WARM UP SELECT * FROM test_table ORDER BY id"));
    }

    @Test
    public void testMergeInto() throws Exception {
        NereidsParser parser = new NereidsParser();
        String sql;
        LogicalPlan logicalPlan;

        // base case
        sql = "MERGE INTO target USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED THEN INSERT VALUES (c1, c2, c3)";
        logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(MergeIntoCommand.class, logicalPlan);

        // base case + target alias
        sql = "MERGE INTO target target USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED THEN INSERT VALUES (c1, c2, c3)";
        logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(MergeIntoCommand.class, logicalPlan);

        // base case + target alias with as
        sql = "MERGE INTO target AS target USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED THEN INSERT VALUES (c1, c2, c3)";
        logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(MergeIntoCommand.class, logicalPlan);

        // base case + insert column list
        sql = "MERGE INTO target USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED THEN INSERT (c1, c2, c3) VALUES (c1, c2, c3)";
        logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(MergeIntoCommand.class, logicalPlan);

        // base case + without not matched
        sql = "MERGE INTO target USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE ";
        logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(MergeIntoCommand.class, logicalPlan);

        // base case + without delete matched
        sql = "MERGE INTO target USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN NOT MATCHED THEN INSERT (c1, c2, c3) VALUES (c1, c2, c3)";
        logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(MergeIntoCommand.class, logicalPlan);

        // base case + without update matched
        sql = "MERGE INTO target USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED THEN INSERT (c1, c2, c3) VALUES (c1, c2, c3)";
        logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(MergeIntoCommand.class, logicalPlan);

        // base case + insert with case predicate
        sql = "MERGE INTO target USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED AND source.c1 < 10 THEN INSERT (c1, c2, c3) VALUES (c1, c2, c3)";
        logicalPlan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(MergeIntoCommand.class, logicalPlan);

        // base case without and matched or not matched
        String invalidSql1 = "MERGE INTO target USING source ON target.c1 = source.c1 ";
        Assertions.assertThrows(ParseException.class, () -> parser.parseSingle(invalidSql1));

        // base case without using
        String invalidSql2 = "MERGE INTO target ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED THEN INSERT VALUES (c1, c2, c3)";
        Assertions.assertThrows(ParseException.class, () -> parser.parseSingle(invalidSql2));

        // base case without on clause
        String invalidSql3 = "MERGE INTO target USING source "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED THEN INSERT VALUES (c1, c2, c3)";
        Assertions.assertThrows(ParseException.class, () -> parser.parseSingle(invalidSql3));

        // base case without target table
        String invalidSql4 = "MERGE INTO USING source ON target.c1 = source.c1 "
                + "WHEN MATCHED AND target.c2 > 5 THEN UPDATE SET c2 = c2 * 5 "
                + "WHEN MATCHED THEN DELETE "
                + "WHEN NOT MATCHED THEN INSERT VALUES (c1, c2, c3)";
        Assertions.assertThrows(ParseException.class, () -> parser.parseSingle(invalidSql4));
    }

    @Test
    public void testUnnest() {
        String sql = "SELECT t.* FROM LATERAL unnest([1,2], ['hi','hello']) WITH ORDINALITY AS t(c1,c2);";
        parsePlan(sql).matches(logicalGenerate().when(plan -> plan.getGenerators().get(0) instanceof Unnest));
    }

    @Test
    public void testDeleteWithOrderByAndLimit() {
        NereidsParser nereidsParser = new NereidsParser();

        // DELETE with ORDER BY and LIMIT
        String sql = "DELETE FROM t ORDER BY c1 LIMIT 10";
        LogicalPlan plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(DeleteFromUsingCommand.class, plan);
        Assertions.assertEquals(StmtType.DELETE, plan.stmtType());

        // DELETE with WHERE, ORDER BY DESC NULLS LAST, and LIMIT with offset
        sql = "DELETE FROM t WHERE c1 > 0 ORDER BY c1 DESC NULLS LAST LIMIT 5, 10";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(DeleteFromUsingCommand.class, plan);

        // DELETE with ORDER BY ASC NULLS FIRST and LIMIT with offset
        sql = "DELETE FROM t ORDER BY c1 ASC NULLS FIRST LIMIT 10, 3";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(DeleteFromUsingCommand.class, plan);

        // DELETE with LIMIT only
        sql = "DELETE FROM t LIMIT 5";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(DeleteFromUsingCommand.class, plan);

        // DELETE with ORDER BY only
        sql = "DELETE FROM t ORDER BY c1";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(DeleteFromUsingCommand.class, plan);

        // DELETE with LIMIT OFFSET syntax
        sql = "DELETE FROM t ORDER BY c1 LIMIT 10 OFFSET 5";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(DeleteFromUsingCommand.class, plan);

        // DELETE with multiple ORDER BY columns
        sql = "DELETE FROM t ORDER BY c1 ASC, c2 DESC LIMIT 10";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(DeleteFromUsingCommand.class, plan);
    }

    @Test
    public void testUpdateWithOrderByAndLimit() {
        NereidsParser nereidsParser = new NereidsParser();

        // UPDATE with ORDER BY and LIMIT
        String sql = "UPDATE t SET c1 = 10 ORDER BY c2 LIMIT 100";
        LogicalPlan plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(UpdateCommand.class, plan);
        Assertions.assertEquals(StmtType.UPDATE, plan.stmtType());

        // UPDATE with WHERE, ORDER BY DESC, and LIMIT with offset
        sql = "UPDATE t SET c1 = 10 WHERE c2 > 5 ORDER BY c2 DESC LIMIT 100, 20";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(UpdateCommand.class, plan);

        // UPDATE with LIMIT only
        sql = "UPDATE t SET c1 = 10 LIMIT 50";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(UpdateCommand.class, plan);

        // UPDATE with ORDER BY only
        sql = "UPDATE t SET c1 = 10 ORDER BY c2 ASC NULLS FIRST";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(UpdateCommand.class, plan);

        // UPDATE with LIMIT OFFSET syntax
        sql = "UPDATE t SET c1 = 10 ORDER BY c2 LIMIT 20 OFFSET 10";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(UpdateCommand.class, plan);

        // UPDATE with multiple ORDER BY columns
        sql = "UPDATE t SET c1 = 10 ORDER BY c2 ASC, c3 DESC NULLS LAST LIMIT 5";
        plan = nereidsParser.parseSingle(sql);
        Assertions.assertInstanceOf(UpdateCommand.class, plan);
    }

    @Test
    public void testIsNullAndIsNotNullExpression() {
        NereidsParser nereidsParser = new NereidsParser();
        String sql = "ISNULL(X) = 1";
        Expression expression = nereidsParser.parseExpression(sql);

        Assertions.assertInstanceOf(EqualTo.class, expression);
        Assertions.assertInstanceOf(IsNull.class, expression.child(0));

        sql = "IS_NULL_PRED(X) = 1";
        expression = nereidsParser.parseExpression(sql);
        Assertions.assertInstanceOf(EqualTo.class, expression);
        Assertions.assertInstanceOf(IsNull.class, expression.child(0));

        sql = "IS_NOT_NULL_PRED(X) = 1";
        expression = nereidsParser.parseExpression(sql);
        Assertions.assertInstanceOf(EqualTo.class, expression);
        Assertions.assertInstanceOf(Not.class, expression.child(0));
        Assertions.assertInstanceOf(IsNull.class, expression.child(0).child(0));
    }

    @Test
    public void testIsTrueAndIsFalseExpression() {
        NereidsParser nereidsParser = new NereidsParser();
        Expression expression = nereidsParser.parseExpression("X IS TRUE");
        Assertions.assertInstanceOf(IsTrue.class, expression);

        expression = nereidsParser.parseExpression("X IS FALSE");
        Assertions.assertInstanceOf(IsFalse.class, expression);

        expression = nereidsParser.parseExpression("X IS NOT TRUE");
        Assertions.assertInstanceOf(Not.class, expression);
        Assertions.assertInstanceOf(IsTrue.class, expression.child(0));

        expression = nereidsParser.parseExpression("X IS NOT FALSE");
        Assertions.assertInstanceOf(Not.class, expression);
        Assertions.assertInstanceOf(IsFalse.class, expression.child(0));
    }
}
