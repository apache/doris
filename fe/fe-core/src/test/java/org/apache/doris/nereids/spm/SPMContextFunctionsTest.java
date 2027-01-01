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
import org.apache.doris.nereids.trees.plans.commands.DropFunctionCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Actual builtin binding, capture, decompile and frozen replay in the FE test catalog. */
class SPMContextFunctionsTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("spm_context_db");
        connectContext.setDatabase("spm_context_db");
        createTable("CREATE TABLE t (k INT, event_time DATETIME(6)) DUPLICATE KEY(k)"
                + " DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        connectContext.getSessionVariable().setEnableSpmFallback(false);
    }

    @Test
    void testDirectContextCallsFreezeAndReplay() throws Exception {
        for (String call : List.of("now()", "current_timestamp()", "localtimestamp()", "localtime()",
                "CURRENT_TIMESTAMP", "LOCALTIMESTAMP", "LOCALTIME", "CURRENT_TIME",
                "current_date()", "curdate()", "CURRENT_DATE", "current_time()", "curtime()",
                "utc_timestamp()", "utc_date()", "utc_time()", "unix_timestamp()",
                "now(3)", "now(6)", "now(9)", "now(1 + 2)", "current_timestamp(3)",
                "localtimestamp(3)", "localtime(3)", "utc_timestamp(3)", "utc_timestamp(9)",
                "utc_time(3)", "current_time(3)", "curtime(3)",
                "database()", "schema()", "current_database()", "current_catalog()",
                "current_user()", "CURRENT_USER", "session_user()", "SESSION_USER", "user()",
                "connection_id()", "last_query_id()", "version()")) {
            String bind = "SELECT " + call + " AS c FROM t WHERE k = 1";
            assertFrozen(bind, bind.replace("k = 1", "k = 2"));
        }
    }

    @Test
    void testAsofUsingBoundaryTraversedOnceAndRetainsNow() throws Exception {
        String query = "SELECT l.k, r.event_time FROM t l ASOF JOIN t r"
                + " MATCH_CONDITION(date_add(l.event_time, INTERVAL day(now()) SECOND)"
                + " >= r.event_time) USING(k) WHERE l.k = 1";
        LogicalPlan parsed = new NereidsParser().parseSingle(query);
        Assertions.assertEquals(Map.of("now/0", 1), SPMContextFunctions.counts(parsed));
        LogicalPlan analyzed = analyzeAndGetLogicalPlanByNereids(query);
        Assertions.assertEquals(Map.of("now/0", 1), SPMContextFunctions.counts(analyzed));
        BaselinePlan baseline = create(query);
        Assertions.assertTrue(baseline.getPlanSql().toLowerCase(java.util.Locale.ROOT).contains("now()"));
        assertFrozen(query, query.replace("k = 1", "k = 2"));

        String variable = query.replace("day(now())", "@v");
        createStatementCtx(variable);
        Exception rejected = Assertions.assertThrows(Exception.class,
                () -> new SPMPlanner().buildBaselineFromSql(connectContext, variable, variable, false));
        Assertions.assertTrue(rejected.getMessage().contains("replay-time context"));
        String alias = "spm_asof_context_clock";
        createFunction("CREATE ALIAS FUNCTION " + alias + "() WITH PARAMETER() AS day(now())");
        try {
            String aliasQuery = query.replace("day(now())", alias + "()");
            assertFrozen(aliasQuery, aliasQuery.replace("k = 1", "k = 2"));
        } finally {
            String sql = "DROP FUNCTION IF EXISTS " + alias + "()";
            DropFunctionCommand command = (DropFunctionCommand) new NereidsParser().parseSingle(sql);
            command.run(connectContext, new StmtExecutor(connectContext, sql));
        }
    }

    @Test
    void testAliasRetainsInvocationAndContextDependency() throws Exception {
        createFunction("CREATE ALIAS FUNCTION spm_who() WITH PARAMETER() AS current_user()");
        createFunction("CREATE ALIAS FUNCTION spm_who_nested() WITH PARAMETER() AS spm_who()");
        try {
            for (String function : List.of("spm_who", "spm_who_nested")) {
                String query = "SELECT " + function + "() AS who, k FROM t WHERE k = 1";
                BaselinePlan baseline = create(query);
                Assertions.assertTrue(baseline.getPlanSql().contains(function + "()"), baseline.getPlanSql());
                Assertions.assertFalse(baseline.getPlanSql().contains("current_user()"), baseline.getPlanSql());
                Assertions.assertTrue(baseline.getSchemaFingerprint().contains("spm_who"));
                assertFrozen(query, query.replace("k = 1", "k = 2"));
            }
        } finally {
            for (String function : List.of("spm_who_nested", "spm_who")) {
                String sql = "DROP FUNCTION IF EXISTS " + function + "()";
                DropFunctionCommand command = (DropFunctionCommand) new NereidsParser().parseSingle(sql);
                command.run(connectContext, new StmtExecutor(connectContext, sql));
            }
        }
    }

    @Test
    void testMinuteKeepsLocalTimeAcrossCaptureAndReplay() throws Exception {
        SessionVariable previous = connectContext.getSessionVariable();
        try {
            connectContext.setSessionVariable(VariableMgr.cloneSessionVariable(previous));
            for (String query : List.of("SELECT minute(from_unixtime(0)) AS m",
                    "SELECT minute(from_unixtime(k)) AS m FROM t WHERE k > 0")) {
                connectContext.getSessionVariable().setTimeZone("+00:00");
                BaselinePlan baseline = create(query);
                String frozen = baseline.getPlanSql();
                Assertions.assertTrue(frozen.contains("from_unixtime("), frozen);
                Assertions.assertFalse(frozen.contains("minute_from_unixtime("), frozen);
                long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
                try {
                    connectContext.getSessionVariable().setTimeZone("+05:30");
                    LogicalPlan plan = replay(query.replace("0", "60"), id);
                    Assertions.assertNotNull(SpmPlannerTestAccess.planReplay(connectContext, plan));
                } finally {
                    connectContext.getSessionBaselineStore().dropBaseline(id);
                }
            }
        } finally {
            connectContext.setSessionVariable(previous);
        }
    }

    @Test
    void testFixedInputsMayFoldButSessionOperationsSurvive() throws Exception {
        String fixed = "SELECT element_at([11,22], length(concat('a','b'))) AS v";
        String folded = create(fixed).getPlanSql();
        Assertions.assertFalse(folded.contains("concat("), folded);
        for (String selector : List.of(
                "day(cast(concat('2024-01-01',' 23:00:00') as datetime))",
                "day(try_cast(concat('2024-01-01',' 23:00:00.123456789') as timestamp_ns))",
                "day(cast(concat('2024-01-01',' 23:00:00+00:00') as datetime))",
                "hour(uuid_v7_to_datetime(to_uuid_or_zero('00000000-0000-7000-8000-000000000000')))+1",
                "cast(array_sum([1.2]) as int)")) {
            String query = "SELECT element_at([11,22], " + selector + ") AS v";
            assertFrozen(query, query.replace("11,22", "33,44"));
        }
    }

    @Test
    void testConcreteSessionValueCallsFreeze() throws Exception {
        for (String query : List.of(
                "SELECT * FROM (VALUES (from_unixtime(0))) d",
                "SELECT k, lv.x AS x FROM t LATERAL VIEW explode(array(from_unixtime(0))) lv AS x WHERE k = 1",
                "SELECT * REPLACE(upper(dayname(DATE '2024-01-01')) AS k) FROM t",
                "SELECT * REPLACE(monthname(DATE '2024-01-01') AS k) FROM t",
                "SELECT * FROM (VALUES (from_second(0), from_millisecond(1), from_microsecond(1),"
                        + " hour_from_unixtime(0))) d")) {
            assertFrozen(query, query);
        }
    }

    @Test
    void testAdditionalConcreteSessionCallsFreeze() throws Exception {
        for (String query : List.of(
                "SELECT * FROM (VALUES (from_unixtime(1 + 2))) d",
                "SELECT * FROM (VALUES (unix_timestamp(DATE '2024-01-01'))) d",
                "SELECT * FROM (VALUES (uuid_v7_to_datetime(to_uuid_or_zero("
                        + "'00000000-0000-7000-8000-000000000000')))) d",
                "SELECT * FROM (VALUES (CAST(CAST('1970-01-01 00:00:00+00:00'"
                        + " AS TIMESTAMPTZ) AS DATETIME(6)))) d",
                "SELECT * REPLACE(CAST('abc' AS INT) AS k) FROM t")) {
            assertFrozen(query, query);
        }
    }

    @Test
    void testImplicitEncryptionModeCallFreeze() throws Exception {
        String query = "SELECT hex(aes_encrypt(CAST(k AS STRING), 'fixture-key')) AS c FROM t WHERE k = 1";
        assertFrozen(query, query.replace("k = 1", "k = 2"));
        String sm4 = query.replace("aes_encrypt", "sm4_encrypt");
        assertFrozen(sm4, sm4.replace("k = 1", "k = 2"));
    }

    @Test
    void testOneRowVolatileOutputIsExportedOnce() throws Exception {
        String query = "SELECT x.`random()` AS a, x.`random()` AS b FROM (SELECT random()) x";
        BaselinePlan baseline = create(query);
        String frozen = baseline.getPlanSql().toLowerCase(java.util.Locale.ROOT);
        Assertions.assertEquals(1, frozen.split("random\\(\\)", -1).length - 1, frozen);
    }

    @Test
    void testNestedContextCallsAndPrecisionMatching() throws Exception {
        for (String query : List.of(
                "SELECT date(now()) AS c FROM t WHERE k = 1",
                "SELECT date(now(3)) AS c FROM t WHERE k = 1",
                "SELECT * FROM (VALUES (NOW())) t",
                "SELECT now() AS c",
                "SELECT l.k, r.event_time FROM t l ASOF JOIN t r"
                        + " MATCH_CONDITION(date_add(l.event_time, INTERVAL unix_timestamp() SECOND)"
                        + " >= r.event_time) USING(k) WHERE l.k = 1",
                "SELECT k FROM t WHERE event_time < now() AND k = 1",
                "SELECT c FROM (SELECT now() AS c, k FROM t) s WHERE k = 1",
                "WITH c AS (SELECT now() AS d, k FROM t) SELECT d FROM c WHERE k = 1",
                "SELECT * REPLACE(now() AS event_time) FROM t WHERE k = 1",
                "SELECT (SELECT max(event_time) FROM t WHERE event_time < now()) AS c FROM t WHERE k = 1")) {
            assertFrozen(query, query.replace("k = 1", "k = 2"));
        }
        String query = "SELECT now(3) AS c FROM t WHERE k = 1";
        BaselinePlan baseline = create(query);
        long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
        try {
            replay("SELECT now(3) AS c FROM t WHERE k = 2", id);
            String different = "SELECT now(6) AS c FROM t WHERE k = 2";
            createStatementCtx(different);
            Assertions.assertNull(new SPMPlanner().tryRewritePlan(new NereidsParser().parseSingle(different),
                    System.currentTimeMillis() + 5000));
        } finally {
            connectContext.getSessionBaselineStore().dropBaseline(id);
        }
    }

    @Test
    void testFrozenClockUsesEachStatementStartAndCallerZone() throws Exception {
        String bind = "SELECT k FROM t WHERE event_time < now() AND k = 1";
        Field field = ConnectContext.class.getDeclaredField("startTimeInstant");
        field.setAccessible(true);
        Instant original = connectContext.getStartTimeInstant();
        SessionVariable previous = connectContext.getSessionVariable();
        try {
            // Ordinary replay would prune the empty mock partition and its clock predicate.
            connectContext.setSessionVariable(VariableMgr.cloneSessionVariable(previous));
            connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
            connectContext.getSessionVariable().setTimeZone("+00:00");
            field.set(connectContext, Instant.parse("2026-01-01T00:00:00Z"));
            BaselinePlan baseline = create(bind);
            long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
            try {
                for (String time : List.of("2026-01-01T00:00:05Z", "2026-01-01T00:00:15Z")) {
                    field.set(connectContext, Instant.parse(time));
                    LogicalPlan replay = replay(bind, id);
                    String physical = SpmPlannerTestAccess.planReplay(connectContext, replay).treeString();
                    Assertions.assertTrue(physical.contains(time.substring(0, 19).replace('T', ' ')), physical);
                }
                connectContext.getSessionVariable().setTimeZone("+08:00");
                field.set(connectContext, Instant.parse("2026-01-01T00:00:15Z"));
                String physical = SpmPlannerTestAccess.planReplay(connectContext, replay(bind, id)).treeString();
                Assertions.assertTrue(physical.contains("2026-01-01 08:00:15"), physical);
            } finally {
                connectContext.getSessionBaselineStore().dropBaseline(id);
            }
        } finally {
            field.set(connectContext, original);
            connectContext.setSessionVariable(previous);
        }
    }

    @Test
    void testLastQueryIdAndConnectionIdAreNotCreatorConstants() throws Exception {
        String query = "SELECT last_query_id() AS q, connection_id() AS c FROM t WHERE k = 1";
        BaselinePlan baseline = create(query);
        long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
        int oldConnection = connectContext.getConnectionId();
        TUniqueId oldQuery = connectContext.queryId();
        try {
            connectContext.setQueryId(new TUniqueId(3, 4));
            connectContext.setQueryId(new TUniqueId(5, 6));
            connectContext.setConnectionId(12345);
            String physical = SpmPlannerTestAccess.planReplay(connectContext, replay(query, id)).treeString();
            Assertions.assertTrue(physical.contains("12345"), physical);
            Assertions.assertTrue(physical.contains(org.apache.doris.common.util.DebugUtil.printId(new TUniqueId(3, 4))), physical);
        } finally {
            connectContext.setConnectionId(oldConnection);
            connectContext.setQueryId(oldQuery);
            connectContext.getSessionBaselineStore().dropBaseline(id);
        }
    }

    @Test
    void testShadowedRenderedBuiltinRejectsFrozenReplay() throws Exception {
        boolean prefer = connectContext.getSessionVariable().preferUdfOverBuiltin;
        try {
            createFunction("CREATE ALIAS FUNCTION now() WITH PARAMETER() AS abs(-42)");
            connectContext.getSessionVariable().preferUdfOverBuiltin = false;
            String query = "SELECT CURRENT_TIMESTAMP AS c FROM t WHERE k = 1";
            createStatementCtx(query);
            BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, query, query, false);
            Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"), baseline.getPlanSql());
            long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
            try {
                LogicalPlan rendered = replay(query, id);
                Assertions.assertTrue(SPMContextFunctions.replayResolvesToBuiltins(rendered, connectContext));
                connectContext.getSessionVariable().preferUdfOverBuiltin = true;
                // The session contract can also reject this change before the resolution check.
                Assertions.assertFalse(SPMContextFunctions.replayResolvesToBuiltins(rendered, connectContext));
                createStatementCtx(query);
                Assertions.assertNull(new SPMPlanner().tryRewritePlan(new NereidsParser().parseSingle(query),
                        System.currentTimeMillis() + 5000));
            } finally {
                connectContext.getSessionBaselineStore().dropBaseline(id);
            }
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = prefer;
            dropNowFunction();
        }
    }

    @Test
    void testConflictingFunctionResolutionHintsSkipReplay() throws Exception {
        boolean prefer = connectContext.getSessionVariable().preferUdfOverBuiltin;
        String query = "SELECT /*+ SET_VAR(prefer_udf_over_builtin=false) */ CURRENT_TIMESTAMP AS c "
                + "FROM (SELECT /*+ SET_VAR(prefer_udf_over_builtin=true) */ k FROM t) s";
        String uniform = query.replace("prefer_udf_over_builtin=true", "prefer_udf_over_builtin=false");
        assertFrozen(uniform, uniform);
        Assertions.assertFalse(SPMPlanTreeSupport.hasNonUniformSetVarHints(new NereidsParser().parseSingle(uniform)));
        Assertions.assertTrue(SPMPlanTreeSupport.hasNonUniformSetVarHints(new NereidsParser().parseSingle(query)));
        createStatementCtx(query);
        try {
            Exception failure = Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                    () -> new SPMPlanner().buildBaselineFromSql(connectContext, query, query, false));
            Assertions.assertTrue(failure.getMessage().contains("SET_VAR assignments cannot be unified"));
            Assertions.assertNull(new SPMPlanner().tryRewritePlan(new NereidsParser().parseSingle(query),
                    System.currentTimeMillis() + 5000));
            createFunction("CREATE ALIAS FUNCTION now() WITH PARAMETER() AS abs(-42)");
            createStatementCtx(query);
            LogicalPlan caller = new NereidsParser().parseSingle(query);
            Assertions.assertFalse(connectContext.getSessionVariable().preferUdfOverBuiltin);
            Assertions.assertNull(new SPMPlanner().tryRewritePlan(caller, System.currentTimeMillis() + 5000));
            Assertions.assertFalse(connectContext.getSessionVariable().preferUdfOverBuiltin,
                    "validation must not mutate the caller session");
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = prefer;
            dropNowFunction();
        }
    }

    private void dropNowFunction() throws Exception {
        String sql = "DROP FUNCTION IF EXISTS now()";
        DropFunctionCommand command = (DropFunctionCommand) new NereidsParser().parseSingle(sql);
        command.run(connectContext, new StmtExecutor(connectContext, sql));
    }

    private BaselinePlan create(String query) throws Exception {
        createStatementCtx(query);
        BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, query, query, false);
        Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"),
                query + ": " + baseline.getPlanSql());
        return baseline;
    }

    private LogicalPlan replay(String query, long id) {
        createStatementCtx(query);
        SPMPlanner planner = new SPMPlanner();
        LogicalPlan caller = new NereidsParser().parseSingle(query);
        LogicalPlan replay = planner.tryRewritePlan(caller, System.currentTimeMillis() + 5000);
        Assertions.assertNotNull(replay, query);
        Assertions.assertEquals(id, planner.getUsedBaselineId(), query);
        if (SPMContextFunctions.counts(caller).isEmpty()) {
            Assertions.assertTrue(SPMContextFunctions.counts(replay).isEmpty(), query);
        } else {
            Assertions.assertFalse(SPMContextFunctions.counts(replay).isEmpty(), query);
        }
        return replay;
    }

    private void assertFrozen(String query, String variant) throws Exception {
        BaselinePlan baseline = create(query);
        long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
        try {
            Assertions.assertNotNull(SpmPlannerTestAccess.planReplay(connectContext, replay(query, id)));
            Assertions.assertNotNull(SpmPlannerTestAccess.planReplay(connectContext, replay(variant, id)));
        } finally {
            connectContext.getSessionBaselineStore().dropBaseline(id);
        }
    }
}
