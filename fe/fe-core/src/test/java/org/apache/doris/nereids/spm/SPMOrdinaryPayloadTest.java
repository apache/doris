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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.placeholder.SPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.commands.DropFunctionCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;

/** General literal payloads use the same REPLACE and VALUES traversal as DECIMAL. */
class SPMOrdinaryPayloadTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("spm_ordinary_payload_db");
        connectContext.setDatabase("spm_ordinary_payload_db");
        createTable("CREATE TABLE t (k INT, s STRING, a ARRAY<INT>, flag BOOLEAN, ts DATETIME(6))"
                + " DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        connectContext.getSessionVariable().setEnableSpmFallback(false);
    }

    @Test
    void testOrdinaryPayloadsFreezeAndRebind() throws Exception {
        for (String[] pair : List.of(
                new String[] {"SELECT * REPLACE('A' AS s) FROM t", "SELECT * REPLACE('BBB' AS s) FROM t"},
                new String[] {"SELECT * REPLACE(k + 1 AS k) FROM t", "SELECT * REPLACE(k + 2 AS k) FROM t"},
                new String[] {"SELECT * FROM (VALUES (1),(2)) x", "SELECT * FROM (VALUES (1),(30000)) x"},
                new String[] {"SELECT * FROM (VALUES (DATE '2024-01-01'),(DATE '2024-01-02')) x",
                        "SELECT * FROM (VALUES (DATE '2024-02-01'),(DATE '2024-02-02')) x"},
                new String[] {"SELECT * REPLACE(s LIKE 'A!_%' ESCAPE '!' AS flag) FROM t",
                        "SELECT * REPLACE(s LIKE 'B!_%' ESCAPE '!' AS flag) FROM t"},
                new String[] {"SELECT * REPLACE(dayname(last_day(DATE '2024-01-01')) AS s) FROM t",
                        "SELECT * REPLACE(dayname(last_day(DATE '2024-02-01')) AS s) FROM t"},
                new String[] {"SELECT * FROM (VALUES (from_unixtime(abs(-3)), now(3))) x",
                        "SELECT * FROM (VALUES (from_unixtime(abs(-30000)), now(3))) x"})) {
            assertPayloadReplay(pair[0], pair[1], null);
        }
    }

    @Test
    void testArrayShapeAndFixedNullPayloadsAfterReload() throws Exception {
        String array = "SELECT * REPLACE([1,2] AS a) FROM t";
        assertPayloadReplay(array, array.replace("[1,2]", "[30000,4]"), "SELECT * REPLACE([30000,4,5] AS a) FROM t");
        String mixed = "SELECT * REPLACE(array(1.2,NULL) AS a) FROM t";
        assertPayloadReplay(mixed, mixed.replace("1.2,NULL", "NULL,3"), mixed.replace("1.2", "NULL"));
        assertPayloadReplay(mixed, mixed.replace("NULL", "10"), mixed.replace("1.2,NULL", "NULL,'10'"));
        assertPayloadReplay(array, array.replace("1,2", "NULL,2"), array.replace("1,2", "NULL,NULL"));
        String escape = "SELECT * REPLACE(s LIKE 'A%' ESCAPE '!' AS flag) FROM t";
        assertPayloadReplay(escape, escape.replace("'!'", "'A'"), escape.replace(" ESCAPE '!'", ""));
        String nullArray = "SELECT * REPLACE([NULL] AS a) FROM t";
        assertPayloadReplay(nullArray, nullArray, "SELECT * REPLACE([1,2] AS a) FROM t", false);
        String bareNull = "SELECT * REPLACE(NULL AS s) FROM t";
        assertPayloadReplay(bareNull, bareNull, "SELECT * REPLACE('BBB' AS s) FROM t");
        // Changing the first cell is legal. Only the second cell's bare NULL stays fixed.
        assertPayloadReplay("SELECT * FROM (VALUES (1),(NULL)) x", "SELECT * FROM (VALUES (30000),(NULL)) x",
                "SELECT * FROM (VALUES (30000),(2)) x");
    }

    private void assertPayloadReplay(String bind, String hit, String miss) throws Exception {
        assertPayloadReplay(bind, hit, miss, true);
    }

    private void assertPayloadReplay(String bind, String hit, String miss, boolean hasMarkers) throws Exception {
        createStatementCtx(bind);
        BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, bind, bind, false);
        Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"),
                bind + ": " + baseline.getPlanSql());
        // A fixed bare NULL has a marker even when only the original value matches.
        Assertions.assertEquals(hasMarkers, !SPMPlanTreeSupport.collectConcretePayloadMarkerIds(
                baseline.getParameterizedBindPlan()).isEmpty(), bind);
        baseline.setParameterizedBindPlan(SPMPlanner.rebuildParameterizedBindPlan(
                baseline.getBindSql(), baseline.getCreatorSqlMode()));
        long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
        try {
            createStatementCtx(hit);
            SPMPlanner planner = new SPMPlanner();
            LogicalPlan replay = planner.tryRewritePlan(parse(hit), System.currentTimeMillis() + 5000);
            Assertions.assertNotNull(replay, hit);
            Assertions.assertEquals(id, planner.getUsedBaselineId(), hit);
            Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(replay));
            Assertions.assertNotNull(SpmPlannerTestAccess.planReplay(connectContext, replay));
            if (miss != null) {
                createStatementCtx(miss);
                Assertions.assertNull(new SPMPlanner().tryRewritePlan(parse(miss),
                        System.currentTimeMillis() + 5000), miss);
            }
        } finally {
            connectContext.getSessionBaselineStore().dropBaseline(id);
        }
    }

    @Test
    void testStructSelectorAliasesAndStackOutputs() throws Exception {
        for (String name : List.of("element_at", "struct_element")) {
            String sql = "SELECT * REPLACE(" + name + "(struct(k, s), 1) + 1 AS k) FROM t";
            assertPayloadReplay(sql, sql.replace("+ 1", "+ 2"), sql.replace(", 1)", ", 2)"));
        }
        String stack = "SELECT k, x, y FROM t LATERAL VIEW stack(2, 1, 2, 3) a AS x, y WHERE k > 0";
        createStatementCtx(stack);
        BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, stack, stack, false);
        Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"), baseline.getPlanSql());
        Assertions.assertTrue(baseline.getPlanSql().contains("named_struct("), baseline.getPlanSql());
        Assertions.assertTrue(baseline.getPlanSql().contains("stack(CAST(2 AS INT), _spm_const_var("),
                baseline.getPlanSql());
    }

    @Test
    void testRebuiltGroupByMirrorMustKeepMarkerPositions() throws Exception {
        String sql = "SELECT k, days_add(TIMESTAMP '2024-01-01 00:00:00', k) AS x,"
                + " days_add(TIMESTAMP '2024-01-01 08:00:00', k) AS y FROM t"
                + " GROUP BY k, days_add(TIMESTAMP '2024-01-01 00:00:00+00:00', k) ORDER BY k";
        String originalZone = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("+00:00");
            createStatementCtx(sql);
            BaselinePlan saved = new SPMPlanner().buildBaselineFromSql(connectContext, sql, sql, false);
            Assertions.assertTrue(saved.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"), saved.getPlanSql());
            // In UTC the group key shares ID 1 with x. At +08:00 it shares ID 1 with y.
            // Both trees have the same two DATETIME markers and match the same SQL.
            for (String zone : List.of("+00:00", "+08:00")) {
                connectContext.getSessionVariable().setTimeZone(zone);
                createStatementCtx(sql);
                BaselinePlan row = saved.copyPersistedScalars();
                LogicalPlan rebuilt = SPMPlanner.rebuildParameterizedBindPlan(sql, row.getCreatorSqlMode());
                row.setParameterizedBindPlan(rebuilt);
                HashMap<Long, Expression> values = new HashMap<>();
                Assertions.assertTrue(SPMPlanTreeSupport.check(rebuilt, parse(sql), values));
                Assertions.assertEquals(2, values.size());
                Assertions.assertEquals("2024-01-01 " + zone.substring(1) + ":00", values.get(1L).toString());
                long id = connectContext.getSessionBaselineStore().createBaseline(row);
                try {
                    SPMPlanner planner = new SPMPlanner();
                    LogicalPlan replay = planner.tryRewritePlan(parse(sql), System.currentTimeMillis() + 5000);
                    if ("+00:00".equals(zone)) {
                        Assertions.assertNotNull(replay);
                        Assertions.assertEquals(id, planner.getUsedBaselineId());
                    } else {
                        Assertions.assertNull(replay, "Reusing the UTC plan would swap x and y");
                    }
                } finally {
                    connectContext.getSessionBaselineStore().dropBaseline(id);
                }
            }
        } finally {
            connectContext.getSessionVariable().setTimeZone(originalZone);
        }
    }

    @Test
    void testStructDereferenceRequiresCastIdentity() throws Exception {
        String original = "SELECT struct(CAST(2 AS INT)).col1 AS c";
        createStatementCtx(original);
        BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, original, original, false);
        Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"), baseline.getPlanSql());
        Assertions.assertTrue(baseline.getPlanSql().contains(
                "element_at(struct(CAST(_spm_const_var(1) AS INT)), 'col1')"), baseline.getPlanSql());
        // Rebuild the bind tree as for a persisted baseline and replay only the frozen SQL.
        baseline.setParameterizedBindPlan(SPMPlanner.rebuildParameterizedBindPlan(
                baseline.getBindSql(), baseline.getCreatorSqlMode()));
        long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
        try {
            for (String query : List.of(original, "SELECT struct(CAST(3 AS INT)).col1 AS c")) {
                createStatementCtx(query);
                SPMPlanner planner = new SPMPlanner();
                LogicalPlan replay = planner.tryRewritePlan(parse(query), System.currentTimeMillis() + 5000);
                Assertions.assertNotNull(replay, query);
                Assertions.assertEquals(id, planner.getUsedBaselineId());
                Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(replay));
            }
            String variant = "SELECT struct(CAST(2 AS BOOLEAN)).col1 AS c";
            createStatementCtx(variant);
            Assertions.assertNull(new SPMPlanner().tryRewritePlan(parse(variant), System.currentTimeMillis() + 5000));
        } finally {
            connectContext.getSessionBaselineStore().dropBaseline(id);
        }
    }

    @Test
    void testFixedPrecisionAndTimezoneAndReplaceableEscape() {
        String precision = "SELECT * REPLACE(now(3) AS ts) FROM t";
        LogicalPlan bind = parameterize(precision);
        Assertions.assertTrue(SPMPlanTreeSupport.collectPlaceholderIds(bind).isEmpty());
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(precision.replace("3", "6")), new HashMap<>()));

        String like = "SELECT * REPLACE(s LIKE 'A!_%' ESCAPE '!' AS flag) FROM t";
        bind = parameterize(like);
        Assertions.assertEquals(2, SPMPlanTreeSupport.collectPlaceholderIds(bind).size());
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(like.replace("A!", "B!")), new HashMap<>()));
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(like.replace("ESCAPE '!'", "ESCAPE '#'")),
                new HashMap<>()));

        String uuid = "SELECT uuid_v7_to_datetime(to_uuid_or_zero('00000000-0000-7000-8000-000000000000'), 'UTC')";
        bind = parameterize(uuid);
        Assertions.assertEquals(1, SPMPlanTreeSupport.collectPlaceholderIds(bind).size());
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(uuid.replace("'UTC'", "'Asia/Shanghai'")),
                new HashMap<>()));
    }

    @Test
    void testNestedContextBindingRequirements() {
        String date = "SELECT * REPLACE(dayname(last_day(DATE '2024-01-01')) AS s) FROM t";
        LogicalPlan bind = parameterize(date);
        Assertions.assertEquals(1, SPMPlanTreeSupport.collectPlaceholderIds(bind).size());
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(date.replace("01-01", "02-01")),
                new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(date.replace("DATE ", "")), new HashMap<>()));
        // Qualified functions may be a supported ALIAS FUNCTION. Parameterization
        // must not decide eligibility from the spelling of a payload function.
        String qualified = date.replace("last_day(", "db.last_day(");
        Assertions.assertEquals(SPMPlanTreeSupport.collectPlaceholderIds(parameterize(
                "SELECT dayname(db.last_day(DATE '2024-01-01')) AS s FROM t")).size(),
                SPMPlanTreeSupport.collectPlaceholderIds(parameterize(qualified)).size());
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(qualified), new HashMap<>()));

        String values = "SELECT * FROM (VALUES (from_unixtime(abs(-3)), now(3))) x";
        bind = parameterize(values);
        Assertions.assertEquals(1, SPMPlanTreeSupport.collectPlaceholderIds(bind).size());
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(values.replace("-3", "-30000")), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(values.replace("now(3)", "now(6)")),
                new HashMap<>()));
        // Source-domain matching, followed by ordinary target admission and rebind,
        // replaces the payload-only nested-call/type-category restriction.
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(values.replace("-3", "-3.0")), new HashMap<>()));
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(values.replace("-3", "-3000000000")),
                new HashMap<>()));
    }

    @Test
    void testNestedWhitelistRejectsShadowingInnerBuiltin() throws Exception {
        boolean prefer = connectContext.getSessionVariable().preferUdfOverBuiltin;
        String query = "SELECT * FROM (VALUES (from_unixtime(abs(-100000)))) x";
        createFunction("CREATE ALIAS FUNCTION abs(INT) WITH PARAMETER(a) AS add(a, 5)");
        try {
            connectContext.getSessionVariable().preferUdfOverBuiltin = false;
            createStatementCtx(query);
            Assertions.assertTrue(SPMContextFunctions.resolvesToBuiltins(parse(query)));
            BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, query, query, false);
            Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"), baseline.getPlanSql());
            long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
            try {
                createStatementCtx(query);
                SPMPlanner planner = new SPMPlanner();
                Assertions.assertNotNull(planner.tryRewritePlan(parse(query), System.currentTimeMillis() + 5000));
                Assertions.assertEquals(id, planner.getUsedBaselineId());
                connectContext.getSessionVariable().preferUdfOverBuiltin = true;
                createStatementCtx(query);
                Assertions.assertFalse(SPMContextFunctions.resolvesToBuiltins(parse(query)));
                Assertions.assertNull(new SPMPlanner().tryRewritePlan(parse(query),
                        System.currentTimeMillis() + 5000));
            } finally {
                connectContext.getSessionBaselineStore().dropBaseline(id);
            }
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = prefer;
            String drop = "DROP FUNCTION IF EXISTS abs(INT)";
            ((DropFunctionCommand) parse(drop)).run(connectContext, new StmtExecutor(connectContext, drop));
        }
    }

    private static LogicalPlan parameterize(String sql) {
        return SPMPlanTreeSupport.transform(parse(sql), new SPMPlaceholderBuilder());
    }

    private static LogicalPlan parse(String sql) {
        return new NereidsParser().parseSingle(sql);
    }
}
