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
                new String[] {"SELECT * REPLACE([1,2] AS a) FROM t",
                        "SELECT * REPLACE([30000,4,5] AS a) FROM t"},
                new String[] {"SELECT * FROM (VALUES (1),(NULL)) x",
                        "SELECT * FROM (VALUES (30000),(2)) x"},
                new String[] {"SELECT * REPLACE([NULL] AS a) FROM t",
                        "SELECT * REPLACE([1,2] AS a) FROM t"},
                new String[] {"SELECT * REPLACE(NULL AS s) FROM t",
                        "SELECT * REPLACE('BBB' AS s) FROM t"},
                new String[] {"SELECT * REPLACE(s LIKE 'A!_%' ESCAPE '!' AS flag) FROM t",
                        "SELECT * REPLACE(s LIKE 'B!_%' ESCAPE '!' AS flag) FROM t"},
                new String[] {"SELECT * REPLACE(dayname(last_day(DATE '2024-01-01')) AS s) FROM t",
                        "SELECT * REPLACE(dayname(last_day(DATE '2024-02-01')) AS s) FROM t"},
                new String[] {"SELECT * FROM (VALUES (from_unixtime(abs(-3)), now(3))) x",
                        "SELECT * FROM (VALUES (from_unixtime(abs(-30000)), now(3))) x"})) {
            createStatementCtx(pair[0]);
            BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, pair[0], pair[0], false);
            Assertions.assertTrue(baseline.getPlanFrozen(), pair[0] + ": " + baseline.getPlanSql());
            Assertions.assertFalse(SPMPlanTreeSupport.collectConcretePayloadMarkerIds(
                    baseline.getParameterizedBindPlan()).isEmpty());
            baseline.setParameterizedBindPlan(SPMPlanner.rebuildParameterizedTrees(
                    baseline.getBindSql(), baseline.getPlanSql(), baseline.getCreatorSqlMode(),
                    baseline.getPlanSqlMode()).first);
            baseline.setParameterizedPlanPlan(null);
            long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
            try {
                createStatementCtx(pair[1]);
                SPMPlanner planner = new SPMPlanner();
                LogicalPlan replay = planner.tryRewritePlan(parse(pair[1]), System.currentTimeMillis() + 5000);
                Assertions.assertNotNull(replay, pair[1]);
                Assertions.assertEquals(id, planner.getUsedBaselineId(), pair[1]);
                Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(replay));
                Assertions.assertNotNull(SPMOptimizer.optimize(connectContext, replay, pair[1], false)
                        .getPhysicalPlan());
            } finally {
                connectContext.getSessionBaselineStore().dropBaseline(id);
            }
        }
    }

    @Test
    void testBindingArgumentsRemainConcrete() {
        String precision = "SELECT * REPLACE(now(3) AS ts) FROM t";
        LogicalPlan bind = parameterize(precision);
        Assertions.assertTrue(SPMPlanTreeSupport.collectPlaceholderIds(bind).isEmpty());
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(precision.replace("3", "6")), new HashMap<>()));

        String like = "SELECT * REPLACE(s LIKE 'A!_%' ESCAPE '!' AS flag) FROM t";
        bind = parameterize(like);
        Assertions.assertEquals(1, SPMPlanTreeSupport.collectPlaceholderIds(bind).size());
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(like.replace("A!", "B!")), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(like.replace("ESCAPE '!'", "ESCAPE '#'")),
                new HashMap<>()));

        String uuid = "SELECT uuid_v7_to_datetime(to_uuid_or_zero('00000000-0000-7000-8000-000000000000'), 'UTC')";
        bind = parameterize(uuid);
        Assertions.assertEquals(1, SPMPlanTreeSupport.collectPlaceholderIds(bind).size());
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(uuid.replace("'UTC'", "'Asia/Shanghai'")),
                new HashMap<>()));
    }

    @Test
    void testNestedWhitelistPreservesBindingRequirements() {
        String date = "SELECT * REPLACE(dayname(last_day(DATE '2024-01-01')) AS s) FROM t";
        LogicalPlan bind = parameterize(date);
        Assertions.assertEquals(1, SPMPlanTreeSupport.collectPlaceholderIds(bind).size());
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(date.replace("01-01", "02-01")),
                new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(date.replace("DATE ", "")), new HashMap<>()));
        Assertions.assertTrue(SPMPlanTreeSupport.collectPlaceholderIds(parameterize(
                date.replace("last_day(", "db.last_day("))).isEmpty());

        String values = "SELECT * FROM (VALUES (from_unixtime(abs(-3)), now(3))) x";
        bind = parameterize(values);
        Assertions.assertEquals(1, SPMPlanTreeSupport.collectPlaceholderIds(bind).size());
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(values.replace("-3", "-30000")), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(values.replace("now(3)", "now(6)")),
                new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(values.replace("-3", "-3.0")), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(values.replace("-3", "-3000000000")),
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
            Assertions.assertTrue(baseline.getPlanFrozen(), baseline.getPlanSql());
            long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
            try {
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
