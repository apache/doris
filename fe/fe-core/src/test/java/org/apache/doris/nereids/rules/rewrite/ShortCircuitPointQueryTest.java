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

import org.apache.doris.catalog.AggStateType;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.FeConstants;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Collections;

/**
 * Regression test:
 * For short-circuit point query, we should not rewrite LogicalOlapScan to LogicalEmptyRelation
 * even if the table partitions are empty. Otherwise PreparedStatement could not cache
 * ShortCircuitQueryContext and may downgrade to normal planning repeatedly.
 */
class ShortCircuitPointQueryTest extends TestWithFeService
        implements MemoPatternMatchSupported {

    @Override
    protected void runBeforeAll() throws Exception {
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
        createTable("CREATE TABLE nested_point (k INT NOT NULL, s STRUCT<a:INT>, v STRING, "
                + "items ARRAY<INT>, attrs MAP<INT,INT>) UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1', 'enable_unique_key_merge_on_write'='true', "
                + "'light_schema_change'='true', 'store_row_column'='true')");
    }

    @Test
    void complexInputsUseNormalScanEvenWhenTheResultIsScalar() {
        for (String expr : new String[] {"s", "struct_element(s, 'a')", "items[1]", "attrs[1]", "v, s"}) {
            rewrite("select " + expr + " from nested_point where k = 1");
            Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery(), expr);
        }
    }

    @Test
    void scalarSlotWithNestedOriginUsesNormalScan() {
        LogicalResultSinkToShortCircuitPointQuery rule = new LogicalResultSinkToShortCircuitPointQuery();
        SlotReference array = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                null, new Column("items", ArrayType.create(Type.INT)), Collections.emptyList());
        Slot projected = array.withNullableAndDataType(true, IntegerType.INSTANCE);
        Assertions.assertFalse(rule.supportsProjection(Collections.singleton(projected)));

        SlotReference field = new SlotReference("s", IntegerType.INSTANCE).withSubPath(Collections.singletonList("a"));
        Assertions.assertFalse(rule.supportsProjection(Collections.singleton(field)));
    }

    @Test
    void storedAggregateStateKeepsPointLookup() {
        // A stored aggregate state encodes its arguments as a binary value, even for a typed slot.
        Column state = new Column("a", new AggStateType("sum", true,
                Collections.singletonList(Type.INT), Collections.singletonList(false)));
        SlotReference slot = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                null, state, Collections.emptyList());
        Assertions.assertTrue(new LogicalResultSinkToShortCircuitPointQuery()
                .supportsProjection(Collections.singleton(slot)));
    }

    @Test
    void hiddenColumnsUseNormalScan() {
        boolean showHidden = connectContext.getSessionVariable().showHiddenColumns();
        try {
            connectContext.getSessionVariable().setShowHiddenColumns(true);
            rewrite("select * from tbl_point_query where `key` = 1");
            Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());
        } finally {
            connectContext.getSessionVariable().setShowHiddenColumns(showHidden);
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
    void testShortCircuitPointQueryKeepOlapScanWhenTableEmpty() {
        boolean originRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;
        try {
            String sql = "select * from tbl_point_query where `key` = 1";
            Plan plan = PlanChecker.from(connectContext)
                    .analyze(sql)
                    .rewrite()
                    .getPlan();

            // short-circuit flag should be set
            Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());
            // should still keep scan node for point query path
            Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalOlapScan));
            Assertions.assertFalse(plan.anyMatch(p -> p instanceof LogicalEmptyRelation));
        } finally {
            FeConstants.runningUnitTest = originRunningUnitTest;
        }
    }

    @Test
    void testArrowFlightSqlConnectionDoesNotUseShortCircuit() throws Exception {
        // The short circuit hands its rows back through PointQueryExecutor, which registers no
        // FlightSqlEndpointsLocation and leaves no Arrow result on the BE, so GetFlightInfo used to fail
        // with "fetch arrow flight schema failed, no FlightSqlEndpointsLocations" and drop the row.
        // An Arrow Flight SQL connection has to plan the normal execution path. See #67368.
        String sql = "select * from tbl_point_query where `key` = 1";
        Field connectTypeField = ConnectContext.class.getDeclaredField("connectType");
        connectTypeField.setAccessible(true);
        ConnectType originConnectType = (ConnectType) connectTypeField.get(connectContext);
        try {
            connectTypeField.set(connectContext, ConnectType.ARROW_FLIGHT_SQL);
            Plan plan = rewrite(sql);

            Assertions.assertFalse(connectContext.getStatementContext().isShortCircuitQuery());
            // And the plan really is the ordinary one: tbl_point_query is empty, so it prunes to a
            // LogicalEmptyRelation, which is exactly what the short circuit suppresses in
            // testShortCircuitPointQueryKeepOlapScanWhenTableEmpty above.
            Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalEmptyRelation));
            Assertions.assertFalse(plan.anyMatch(p -> p instanceof LogicalOlapScan));
        } finally {
            connectTypeField.set(connectContext, originConnectType);
        }

        // The very same statement still short circuits on a MySQL connection.
        rewrite(sql);
        Assertions.assertTrue(connectContext.getStatementContext().isShortCircuitQuery());
    }

    private Plan rewrite(String sql) {
        boolean originRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;
        try {
            return PlanChecker.from(connectContext)
                    .analyze(sql)
                    .rewrite()
                    .getPlan();
        } finally {
            FeConstants.runningUnitTest = originRunningUnitTest;
        }
    }
}
