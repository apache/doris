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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.datasource.doris.RemoteOlapTable;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.qe.protocol.ClientRequest;
import org.apache.doris.qe.protocol.FakeClientRequest;
import org.apache.doris.qe.protocol.FakeFlightProtocolAdapter;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Regression test:
 * For short-circuit point query, we should not rewrite LogicalOlapScan to LogicalEmptyRelation
 * even if the table partitions are empty or partition pruning selects no partitions.
 * Current execution still needs the scan to initialize the point-query path; PreparedStatement
 * cacheability for empty selected partitions is handled separately.
 */
class ShortCircuitPointQueryTest extends TestWithFeService
        implements MemoPatternMatchSupported {

    @Override
    protected void runBeforeAll() throws Exception {
        Config.enable_feature_changelog = true;
        createDatabase("test");
        useDatabase("test");
        createTable("CREATE TABLE `tbl_point_query` (\n"
                + "  `key` int(11) NULL,\n"
                + "  `v1` varchar(30) NULL\n"
                + ") ENGINE=OLAP\n"
                + "UNIQUE KEY(`key`)\n"
                + "DISTRIBUTED BY HASH(`key`) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\",\n"
                + "  \"enable_unique_key_merge_on_write\" = \"true\",\n"
                + "  \"light_schema_change\" = \"true\",\n"
                + "  \"store_row_column\" = \"true\"\n"
                + ");");
        createTable("CREATE TABLE `tbl_partitioned_point_query` (\n"
                + "  `order_id` bigint NOT NULL,\n"
                + "  `pay_date` date NOT NULL,\n"
                + "  `v1` varchar(30) NULL\n"
                + ") ENGINE=OLAP\n"
                + "UNIQUE KEY(`order_id`, `pay_date`)\n"
                + "PARTITION BY RANGE(`pay_date`) (\n"
                + "  PARTITION `p20260805` VALUES [(\"2026-08-05\"), (\"2026-08-06\"))\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(`order_id`) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\",\n"
                + "  \"enable_unique_key_merge_on_write\" = \"true\",\n"
                + "  \"light_schema_change\" = \"true\",\n"
                + "  \"store_row_column\" = \"true\"\n"
                + ");");
        createTable("CREATE TABLE nested_point (k INT NOT NULL, s STRUCT<a:INT>, v STRING, "
                + "items ARRAY<INT>, attrs MAP<INT,INT>) UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1', 'enable_unique_key_merge_on_write'='true', "
                + "'light_schema_change'='true', 'store_row_column'='true')");
        // Carries both __DORIS_VERSION_COL__ and __DORIS_COMMIT_TSO_COL__.
        createTable("CREATE TABLE `tbl_changelog_point_query` (\n"
                + "  `key` int(11) NULL,\n"
                + "  `v1` varchar(30) NULL\n"
                + ") ENGINE=OLAP\n"
                + "UNIQUE KEY(`key`)\n"
                + "DISTRIBUTED BY HASH(`key`) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\",\n"
                + "  \"enable_unique_key_merge_on_write\" = \"true\",\n"
                + "  \"light_schema_change\" = \"true\",\n"
                + "  \"store_row_column\" = \"true\",\n"
                + "  \"changelog.enable\" = \"true\"\n"
                + ");");
    }

    @Test
    void complexInputsUseNormalScanEvenWhenTheResultIsScalar() {
        for (String expr : new String[] {"s", "struct_element(s, 'a')", "items[1]", "attrs[1]", "v, s"}) {
            rewrite("select " + expr + " from nested_point where k = 1");
            Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery(), expr);
        }
    }

    @Test
    void storedAggregateStateKeepsPointLookup() throws Exception {
        boolean previous = Config.enable_non_aggregate_table_state_types;
        try {
            Config.enable_non_aggregate_table_state_types = true;
            createTable("CREATE TABLE state_point (k INT NOT NULL, v INT) UNIQUE KEY(k) "
                    + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1', "
                    + "'enable_unique_key_merge_on_write'='true', 'store_row_column'='true')");
            alterTableSync("ALTER TABLE state_point ADD COLUMN a AGG_STATE<SUM(INT NOT NULL)>");
            rewrite("select sum_finalize(a) from state_point where k = 1");
            Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());
        } finally {
            Config.enable_non_aggregate_table_state_types = previous;
        }
    }

    @Test
    void sinkWithoutProjectChecksTheSelectedColumn() throws Exception {
        Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) database.getTableOrMetaException("nested_point");
        for (String column : new String[] {"s", "v"}) {
            // Build the sink directly so a surviving Project cannot satisfy the other rule instead.
            LogicalOlapScan scan = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(), table);
            Slot key = scan.getOutput().stream().filter(slot -> slot.getName().equals("k")).findFirst().get();
            Slot output = scan.getOutput().stream().filter(slot -> slot.getName().equals(column)).findFirst().get();
            LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(
                    Collections.singleton(new EqualTo(key, new IntegerLiteral(1))), scan);
            LogicalResultSink<LogicalFilter<LogicalOlapScan>> sink = new LogicalResultSink<>(
                    Collections.singletonList(output), filter);
            PlanChecker checker = PlanChecker.from(connectContext, sink);
            checker.applyTopDown(new LogicalResultSinkToShortCircuitPointQuery());
            Assertions.assertEquals(column.equals("v"),
                    checker.getCascadesContext().getStatementContext().isShortCircuitQuery(), column);
        }
    }

    @Test
    void scalarInputsOnATableWithComplexColumnsStillUsePointLookup() {
        for (String expr : new String[] {"v", "length(v)", "k + 1", "ifnull(v, 'empty')"}) {
            rewrite("select " + expr + " from nested_point where k = 1");
            Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery(), expr);
        }
    }

    @Test
    void testHiddenColumnsDoNotUseShortCircuit() {
        // The row store returned 0 for __DORIS_VERSION_COL__ and __DORIS_COMMIT_TSO_COL__ instead
        // of the rowset version and commit TSO.
        rewrite("select __DORIS_VERSION_COL__ from tbl_changelog_point_query where `key` = 1");
        Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());

        rewrite("select __DORIS_COMMIT_TSO_COL__, v1 from tbl_changelog_point_query where `key` = 1");
        Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());

        rewrite("select __DORIS_COMMIT_TSO_COL__ + 1 from tbl_changelog_point_query where `key` = 1");
        Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());

        rewrite("select __DORIS_DELETE_SIGN__, v1 from tbl_changelog_point_query where `key` = 1");
        Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());

        // show_hidden_columns makes `select *` return hidden columns as well.
        boolean originalShowHidden = connectContext.getSessionVariable().showHiddenColumns();
        try {
            connectContext.getSessionVariable().setShowHiddenColumns(true);
            rewrite("select * from tbl_changelog_point_query where `key` = 1");
            Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());
        } finally {
            connectContext.getSessionVariable().setShowHiddenColumns(originalShowHidden);
        }
    }

    @Test
    void testQueryWithoutHiddenColumnsUsesShortCircuit() {
        // `select *` skips hidden columns by default.
        rewrite("select * from tbl_changelog_point_query where `key` = 1");
        Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());

        rewrite("select v1 from tbl_changelog_point_query where `key` = 1");
        Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());
    }

    @Test
    void testShortCircuitPointQueryKeepOlapScanWhenTableEmpty() {
        Plan plan = rewrite("select * from tbl_point_query where `key` = 1");

        Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());
        Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalOlapScan));
        Assertions.assertFalse(plan.anyMatch(p -> p instanceof LogicalEmptyRelation));
    }

    @Test
    void testShortCircuitPointQueryKeepOlapScanWhenNoPartitionMatches() {
        Plan plan = rewrite("select * from tbl_partitioned_point_query "
                + "where order_id = 1 and pay_date = '2026-08-04'");

        Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());
        Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalOlapScan
                && ((LogicalOlapScan) p).isPartitionPruned()
                && ((LogicalOlapScan) p).getSelectedPartitionIds().isEmpty()
                && ((LogicalOlapScan) p).hasPartitionPredicate()));
        Assertions.assertFalse(plan.anyMatch(p -> p instanceof LogicalEmptyRelation));
    }

    @Test
    void testNonPointQueryWithNoMatchingPartitionPrunesToEmptyRelation() {
        Plan plan = rewrite("select * from tbl_partitioned_point_query "
                + "where pay_date = '2026-08-04'");

        Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());
        Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalEmptyRelation));
        Assertions.assertFalse(plan.anyMatch(p -> p instanceof LogicalOlapScan));
    }

    @Test
    void testShortCircuitPointQueryWithMatchingPartitionKeepsSelectedPartition() {
        Plan plan = rewrite("select * from tbl_partitioned_point_query "
                + "where order_id = 1 and pay_date = '2026-08-05'");

        Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());
        Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalOlapScan
                && ((LogicalOlapScan) p).isPartitionPruned()
                && !((LogicalOlapScan) p).getSelectedPartitionIds().isEmpty()));
        Assertions.assertFalse(plan.anyMatch(p -> p instanceof LogicalEmptyRelation));
    }

    @Test
    void testPointQueryWithManualPartitionDoesNotUseShortCircuit() {
        rewrite("select * from tbl_partitioned_point_query partition(p20260805) "
                + "where order_id = 1 and pay_date = '2026-08-05'");

        Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());
    }

    @Test
    void testPointQueryWithManualTabletDoesNotUseShortCircuit() throws Exception {
        long tabletId = getTabletId("p20260805");
        rewrite("select * from tbl_partitioned_point_query tablet(" + tabletId + ") "
                + "where order_id = 1 and pay_date = '2026-08-05'");

        Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());
    }

    // A point query that is executed again puts its new values on the slots noted here.
    @Test
    void testOnlyAnExecutionNotesTheSlotsOfItsParameters() {
        try {
            for (FakeClientRequest request : new FakeClientRequest[] {FakeClientRequest.IDLE, FakeClientRequest.QUERY,
                    FakeClientRequest.PREPARE, FakeClientRequest.EXECUTE}) {
                connectContext.setCommand(request);
                LogicalPlanAdapter statement = (LogicalPlanAdapter) new NereidsParser()
                        .parseSQL("select * from tbl_point_query where `key` = ?").get(0);
                StatementContext statementContext = statement.getStatementContext();
                statementContext.setConnectContext(connectContext);
                connectContext.setStatementContext(statementContext);
                PlaceholderId parameter = statementContext.getPlaceholders().get(0).getPlaceholderId();
                statementContext.getIdToPlaceholderRealExpr().put(parameter, new IntegerLiteral(1));

                CascadesContext.initContext(statementContext, statement.getLogicalPlan(), PhysicalProperties.ANY)
                        .newAnalyzer().analyze();

                SlotReference slot = statementContext.getIdToComparisonSlot().get(parameter);
                Assertions.assertEquals(request == FakeClientRequest.EXECUTE ? "key" : null,
                        slot == null ? null : slot.getName(), request.name());
            }
        } finally {
            connectContext.setCommand(ClientRequest.IDLE);
        }
    }

    @Test
    void testRemoteOlapTableDoesNotUseShortCircuit() throws Exception {
        Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) database.getTableOrMetaException("tbl_point_query");
        RemoteOlapTable remoteTable = RemoteOlapTable.fromOlapTable(table);
        LogicalOlapScan scan = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(), remoteTable);

        Assertions.assertTrue(connectContext.getSessionVariable().isEnableShortCircuitQuery());
        Assertions.assertTrue(remoteTable.getEnableLightSchemaChange());
        Assertions.assertTrue(remoteTable.getEnableUniqueKeyMergeOnWrite());
        Assertions.assertTrue(remoteTable.storeRowColumn());
        Assertions.assertFalse(new LogicalResultSinkToShortCircuitPointQuery()
                .scanMatchShortCircuitCondition(scan));
    }

    @Test
    void testTableWithHiddenKeyColumnDoesNotUseShortCircuit() throws Exception {
        Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) database.getTableOrMetaException("tbl_point_query");
        LogicalResultSinkToShortCircuitPointQuery rule = new LogicalResultSinkToShortCircuitPointQuery();
        Assertions.assertTrue(rule.scanMatchShortCircuitCondition(
                new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(), table)));

        // Unique-key IVM MVs carry hidden key columns such as __DORIS_IVM_ROW_ID_COL__, which the
        // point query executor cannot fill from the visible key predicates.
        Column hiddenKey = new Column(Column.IVM_ROW_ID_COL, Type.BIGINT);
        hiddenKey.setIsKey(true);
        hiddenKey.setIsVisible(false);
        List<Column> schemaWithHiddenKey = new ArrayList<>(table.getBaseSchema(true));
        schemaWithHiddenKey.add(1, hiddenKey);
        OlapTable tableWithHiddenKey = Mockito.spy(table);
        Mockito.doReturn(schemaWithHiddenKey).when(tableWithHiddenKey).getBaseSchema(true);
        Assertions.assertFalse(rule.scanMatchShortCircuitCondition(
                new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(), tableWithHiddenKey)));
    }

    @Test
    void testArrowFlightSqlConnectionDoesNotUseShortCircuit() throws Exception {
        // The short circuit hands its rows back through PointQueryExecutor, which leaves no Arrow result on
        // the BE that a client could be sent to, so GetFlightInfo used to fail
        // with "fetch arrow flight schema failed, no FlightSqlEndpointsLocations" and drop the row.
        // An Arrow Flight SQL connection has to plan the normal execution path. See #67368.
        ConnectContext flightContext = new ConnectContext(new FakeFlightProtocolAdapter("test-peer-identity"));
        flightContext.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        flightContext.setRemoteIP(connectContext.getRemoteIP());
        flightContext.setEnv(Env.getCurrentEnv());
        flightContext.setSessionVariable(VariableMgr.cloneSessionVariable(connectContext.getSessionVariable()));
        flightContext.setDatabase(connectContext.getDatabase());
        // The rule reads the connection through ConnectContext.get().
        flightContext.setThreadLocalInfo();
        try {
            Plan plan = rewrite(flightContext, "select * from tbl_point_query where `key` = 1");

            Assertions.assertFalse(flightContext.getStatementContext().isShortCircuitQuery());
            // And the plan really is the ordinary one: tbl_point_query is empty, so it prunes to a
            // LogicalEmptyRelation, which is exactly what the short circuit suppresses in
            // testShortCircuitPointQueryKeepOlapScanWhenTableEmpty above.
            Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalEmptyRelation));
            Assertions.assertFalse(plan.anyMatch(p -> p instanceof LogicalOlapScan));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // The very same statement still short circuits on a MySQL connection.
        rewrite("select * from tbl_point_query where `key` = 1");
        Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());
    }

    private long getTabletId(String partitionName) throws Exception {
        Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) database.getTableOrMetaException("tbl_partitioned_point_query");
        Tablet tablet = table.getPartition(partitionName).getBaseIndex().getTablets().iterator().next();
        return tablet.getId();
    }

    private Plan rewrite(String sql) {
        return rewrite(connectContext, sql);
    }

    private Plan rewrite(ConnectContext ctx, String sql) {
        boolean originRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;
        try {
            return PlanChecker.from(ctx)
                    .analyze(sql)
                    .rewrite()
                    .getPlan();
        } finally {
            FeConstants.runningUnitTest = originRunningUnitTest;
        }
    }
}
