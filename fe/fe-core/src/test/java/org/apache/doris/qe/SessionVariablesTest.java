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

package org.apache.doris.qe;

import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ExceptionChecker;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.VariableAnnotation;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.rewrite.eageraggregation.EagerAggHints.Action;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;

public class SessionVariablesTest extends TestWithFeService {

    private SessionVariable sessionVariable;
    private int numOfForwardVars;

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase("test_d");
        useDatabase("test_d");
        // Skip creating an OLAP table because these cases only validate session-variable behavior and parsing.

        sessionVariable = new SessionVariable();
        Field[] fields = SessionVariable.class.getDeclaredFields();
        for (Field f : fields) {
            VarAttrDef.VarAttr varAttr = f.getAnnotation(VarAttrDef.VarAttr.class);
            if (varAttr == null || !(varAttr.needForward() || varAttr.affectQueryResultInPlan()
                    || varAttr.affectQueryResultInExecution())) {
                continue;
            }
            numOfForwardVars++;
        }
    }

    @Test
    public void testForwardSessionVariables() {
        Map<String, String> vars = sessionVariable.getForwardVariables();
        Assertions.assertTrue(numOfForwardVars >= 6);
        Assertions.assertEquals(numOfForwardVars, vars.size());

        vars.put(SessionVariable.ENABLE_PROFILE, "true");
        vars.put(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE, "ERROR");
        sessionVariable.setForwardedSessionVariables(vars);
        Assertions.assertTrue(sessionVariable.enableProfile);
        Assertions.assertEquals(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR,
                sessionVariable.getInsertVisibleTimeoutReturnMode());
        Assertions.assertEquals(SessionVariable.InsertVisibleTimeoutReturnMode.ERROR,
                sessionVariable.getInsertVisibleTimeoutReturnModeEnum());
    }

    @Test
    public void testForwardIndexDiskUsageLimits() {
        // A forwarded index_disk_usage query is planned by the master, so the scan limits the
        // client set must travel with the statement.
        SessionVariable follower = new SessionVariable();
        follower.indexDiskUsageMaxTablets = 7;
        follower.indexDiskUsagePositionDetailMaxTablets = 3;
        Map<String, String> vars = follower.getForwardVariables();
        Assertions.assertEquals("7", vars.get(SessionVariable.INDEX_DISK_USAGE_MAX_TABLETS));
        Assertions.assertEquals("3", vars.get(SessionVariable.INDEX_DISK_USAGE_POSITION_DETAIL_MAX_TABLETS));

        SessionVariable master = new SessionVariable();
        master.setForwardedSessionVariables(vars);
        Assertions.assertEquals(7, master.indexDiskUsageMaxTablets);
        Assertions.assertEquals(3, master.indexDiskUsagePositionDetailMaxTablets);
    }

    @Test
    public void testForwardKeepIsNotNullThreshold() {
        for (long threshold : new long[] {1L, -1L}) {
            SessionVariable follower = new SessionVariable();
            follower.keepIsNotNullNumNullsThreshold = threshold;
            Map<String, String> vars = follower.getForwardVariables();
            Assertions.assertEquals(Long.toString(threshold),
                    vars.get(SessionVariable.KEEP_IS_NOT_NULL_NUM_NULLS_THRESHOLD));

            SessionVariable master = new SessionVariable();
            master.setForwardedSessionVariables(vars);
            Assertions.assertEquals(threshold, master.keepIsNotNullNumNullsThreshold);
        }
    }

    @Test
    public void testForwardQueryCacheVariables() {
        // A forwarded statement is planned by the master in a fresh
        // ConnectContext that only sees what getForwardVariables() sends, so
        // every session variable the query cache reads at plan time must
        // travel: the switch and its incremental companion (both planner gates
        // and the eligibility check), and the three the cache param carries
        // (a forced refresh must not be dropped, and entries must be sized by
        // the session's limits, not the master's defaults).
        SessionVariable follower = new SessionVariable();
        follower.setEnableQueryCache(true);
        follower.setEnableQueryCacheIncremental(true);
        follower.setQueryCacheForceRefresh(true);
        follower.setQueryCacheEntryMaxBytes(4096);
        follower.setQueryCacheEntryMaxRows(64);
        Map<String, String> vars = follower.getForwardVariables();
        Assertions.assertEquals("true", vars.get(SessionVariable.ENABLE_QUERY_CACHE));
        Assertions.assertEquals("true", vars.get(SessionVariable.ENABLE_QUERY_CACHE_INCREMENTAL));
        Assertions.assertEquals("true", vars.get(SessionVariable.QUERY_CACHE_FORCE_REFRESH));
        Assertions.assertEquals("4096", vars.get(SessionVariable.QUERY_CACHE_ENTRY_MAX_BYTES));
        Assertions.assertEquals("64", vars.get(SessionVariable.QUERY_CACHE_ENTRY_MAX_ROWS));

        SessionVariable master = new SessionVariable();
        Assertions.assertFalse(master.getEnableQueryCache());
        Assertions.assertFalse(master.getEnableQueryCacheIncremental());
        master.setForwardedSessionVariables(vars);
        Assertions.assertTrue(master.getEnableQueryCache());
        Assertions.assertTrue(master.getEnableQueryCacheIncremental());
        Assertions.assertTrue(master.isQueryCacheForceRefresh());
        Assertions.assertEquals(4096, master.getQueryCacheEntryMaxBytes());
        Assertions.assertEquals(64, master.getQueryCacheEntryMaxRows());
    }

    @Test
    public void testCloudGetVersionWaitForPendingTxn() throws Exception {
        SessionVariable session = new SessionVariable();
        SessionVariable forwarded = new SessionVariable();
        Assertions.assertFalse(session.cloudGetVersionWaitForPendingTxn);
        for (boolean waitForPendingTxn : new boolean[] {true, false}) {
            VariableMgr.setVar(session, new SetVar(SetType.SESSION,
                    SessionVariable.CLOUD_GET_VERSION_WAIT_FOR_PENDING_TXN,
                    new StringLiteral(Boolean.toString(waitForPendingTxn))));
            Assertions.assertEquals(waitForPendingTxn, session.cloudGetVersionWaitForPendingTxn);
            Map<String, String> vars = session.getForwardVariables();
            Assertions.assertEquals(Boolean.toString(waitForPendingTxn),
                    vars.get(SessionVariable.CLOUD_GET_VERSION_WAIT_FOR_PENDING_TXN));
            forwarded.setForwardedSessionVariables(vars);
            Assertions.assertEquals(waitForPendingTxn, forwarded.cloudGetVersionWaitForPendingTxn);
        }
    }

    @Test
    public void testInsertVisibleTimeoutReturnMode() throws Exception {
        connectContext.setThreadLocalInfo();
        SessionVariable sessionVar = connectContext.getSessionVariable();

        VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE, new StringLiteral("ERROR")));
        Assertions.assertEquals(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR,
                sessionVar.getInsertVisibleTimeoutReturnMode());
        Assertions.assertEquals(SessionVariable.InsertVisibleTimeoutReturnMode.ERROR,
                sessionVar.getInsertVisibleTimeoutReturnModeEnum());
        Assertions.assertEquals(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR,
                sessionVar.getForwardVariables().get(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE));

        SessionVariable restored = new SessionVariable();
        restored.readFromJson("{\"insert_visible_timeout_return_mode\":\"ERROR\"}");
        Assertions.assertEquals(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR,
                restored.getInsertVisibleTimeoutReturnMode());
        Assertions.assertEquals(SessionVariable.InsertVisibleTimeoutReturnMode.ERROR,
                restored.getInsertVisibleTimeoutReturnModeEnum());

        // Verify map restore keeps accepting canonical string tokens without extra normalization hooks.
        Map<String, String> restoredMap = new HashMap<>();
        restoredMap.put(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE, "ERROR");
        restored.readFromMap(restoredMap);
        Assertions.assertEquals(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR,
                restored.getInsertVisibleTimeoutReturnMode());
        Assertions.assertEquals(SessionVariable.InsertVisibleTimeoutReturnMode.ERROR,
                restored.getInsertVisibleTimeoutReturnModeEnum());

        Map<String, String> forwardVars = sessionVar.getForwardVariables();
        forwardVars.put(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE, "ERROR");
        restored.setForwardedSessionVariables(forwardVars);
        Assertions.assertEquals(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR,
                restored.getInsertVisibleTimeoutReturnMode());
        Assertions.assertEquals(SessionVariable.InsertVisibleTimeoutReturnMode.ERROR,
                restored.getInsertVisibleTimeoutReturnModeEnum());

        Field field = SessionVariable.class.getDeclaredField("insertVisibleTimeoutReturnMode");
        VarAttrDef.VarAttr varAttr = field.getAnnotation(VarAttrDef.VarAttr.class);
        Assertions.assertEquals(
                "Controls the status returned to the client when a normal internal-table INSERT times out "
                        + "while waiting for publish visibility.",
                varAttr.description());
        Assertions.assertArrayEquals(new String[] {
                SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_COMMITTED,
                SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR
        }, varAttr.options());

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "insertVisibleTimeoutReturnMode value is invalid",
                () -> VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                        SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE, new StringLiteral("unexpected"))));
    }

    @Test
    public void testInsertVisibleTimeoutReturnModeDefaultsAndCheckerBranches() {
        // Cover the default branch and the helper methods used by setter/checker paths.
        SessionVariable sessionVar = new SessionVariable();
        Assertions.assertEquals(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_COMMITTED,
                sessionVar.getInsertVisibleTimeoutReturnMode());
        Assertions.assertFalse(sessionVar.isInsertVisibleTimeoutReturnError());

        // Verify setter normalization is case-insensitive and stores the canonical lowercase value.
        sessionVar.setInsertVisibleTimeoutReturnMode("ErRoR");
        Assertions.assertEquals(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR,
                sessionVar.getInsertVisibleTimeoutReturnMode());
        Assertions.assertEquals(SessionVariable.InsertVisibleTimeoutReturnMode.ERROR,
                sessionVar.getInsertVisibleTimeoutReturnModeEnum());
        Assertions.assertTrue(sessionVar.isInsertVisibleTimeoutReturnError());

        ExceptionChecker.expectThrowsWithMsg(UnsupportedOperationException.class,
                "insertVisibleTimeoutReturnMode value is empty",
                () -> sessionVar.checkInsertVisibleTimeoutReturnMode(""));
    }

    @Test
    public void testFlussUnionReadModeRejectsInvalidValuesAtSetTime() throws Exception {
        SessionVariable sessionVar = new SessionVariable();
        Field field = SessionVariable.class.getDeclaredField("flussUnionReadMode");
        VarAttrDef.VarAttr varAttr = field.getAnnotation(VarAttrDef.VarAttr.class);
        Assertions.assertEquals("checkFlussUnionReadMode", varAttr.checker());

        VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                SessionVariable.FLUSS_UNION_READ_MODE, new StringLiteral("ReQuIrEd")));
        Assertions.assertEquals("ReQuIrEd", sessionVar.flussUnionReadMode);
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "fluss_union_read_mode value is invalid",
                () -> VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                        SessionVariable.FLUSS_UNION_READ_MODE, new StringLiteral("nonsense"))));
    }

    @Test
    public void testLanceFragmentsPerSplitReachesConnectorsAndRejectsNegativeValues() throws Exception {
        SessionVariable sessionVar = new SessionVariable();
        VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION, SessionVariable.LANCE_FRAGMENTS_PER_SPLIT,
                new IntLiteral(3)));
        Assertions.assertEquals(3, sessionVar.lanceFragmentsPerSplit);
        // The lance connector reads it from the session properties, which carry only visible variables.
        Assertions.assertEquals("3", VariableMgr.toMap(sessionVar).get(SessionVariable.LANCE_FRAGMENTS_PER_SPLIT));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "lance_fragments_per_split must be non-negative",
                () -> VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                        SessionVariable.LANCE_FRAGMENTS_PER_SPLIT, new IntLiteral(-1))));
        Assertions.assertEquals(3, sessionVar.lanceFragmentsPerSplit);
    }

    @Test
    public void testLanceZoneMapPruningDefaultsToDisabledAndReachesConnectors() throws Exception {
        SessionVariable sessionVar = new SessionVariable();
        Assertions.assertFalse(sessionVar.enableLanceZoneMapPruning);
        Assertions.assertEquals("false",
                VariableMgr.toMap(sessionVar).get(SessionVariable.ENABLE_LANCE_ZONEMAP_PRUNING));

        VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                SessionVariable.ENABLE_LANCE_ZONEMAP_PRUNING, new BoolLiteral(true)));
        Assertions.assertTrue(sessionVar.enableLanceZoneMapPruning);
        Assertions.assertEquals("true",
                VariableMgr.toMap(sessionVar).get(SessionVariable.ENABLE_LANCE_ZONEMAP_PRUNING));
        SessionVariable forwarded = new SessionVariable();
        forwarded.setForwardedSessionVariables(sessionVar.getForwardVariables());
        Assertions.assertTrue(forwarded.enableLanceZoneMapPruning);

        VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                SessionVariable.ENABLE_LANCE_ZONEMAP_PRUNING, new BoolLiteral(false)));
        Assertions.assertFalse(sessionVar.enableLanceZoneMapPruning);
        Assertions.assertEquals("false",
                VariableMgr.toMap(sessionVar).get(SessionVariable.ENABLE_LANCE_ZONEMAP_PRUNING));
        forwarded.setForwardedSessionVariables(sessionVar.getForwardVariables());
        Assertions.assertFalse(forwarded.enableLanceZoneMapPruning);
    }

    @Test
    public void testRuntimeFilterBroadcastJoinProducerNumDescription() throws Exception {
        SessionVariable sessionVar = new SessionVariable();
        Assertions.assertEquals(3, sessionVar.getRuntimeFilterBroadcastJoinProducerNum());

        Field field = SessionVariable.class.getDeclaredField("runtimeFilterBroadcastJoinProducerNum");
        VarAttrDef.VarAttr varAttr = field.getAnnotation(VarAttrDef.VarAttr.class);
        Assertions.assertEquals(
                "Controls the number of producer BEs for each broadcast join runtime filter in "
                        + "the Nereids distributed planner. Values less than or equal to 0 disable the limit.",
                varAttr.description());
    }

    @Test
    public void testExternalTableBatchModeDefaultsAndFuzzyAttribute() throws Exception {
        SessionVariable sessionVar = new SessionVariable();
        Assertions.assertTrue(sessionVar.getEnableExternalTableBatchMode());
        Assertions.assertEquals(1, sessionVar.getNumPartitionsInBatchMode());
        Assertions.assertEquals(1, sessionVar.getNumFilesInBatchMode());
        Assertions.assertEquals(8, sessionVar.getSplitBatchSize());
        Assertions.assertEquals(1024, sessionVar.getSplitQueueCapacity());

        Field field = SessionVariable.class.getDeclaredField("enableExternalTableBatchMode");
        VarAttrDef.VarAttr varAttr = field.getAnnotation(VarAttrDef.VarAttr.class);
        Assertions.assertTrue(varAttr.fuzzy());
    }

    @Test
    public void testFileScannerOptionIsDeprecatedAndCannotSelectV1() throws Exception {
        SessionVariable sessionVar = new SessionVariable();
        sessionVar.enableFileScannerV2 = false;
        Assertions.assertTrue(sessionVar.toThrift().isEnableFileScannerV2());

        Field field = SessionVariable.class.getDeclaredField("enableFileScannerV2");
        VarAttrDef.VarAttr varAttr = field.getAnnotation(VarAttrDef.VarAttr.class);
        Assertions.assertEquals(VariableAnnotation.DEPRECATED, varAttr.varType());
        Assertions.assertFalse(varAttr.fuzzy());
    }

    @Test
    public void testForceEagerAggHintParseWhenSetSessionVariable() throws Exception {
        SessionVariable sessionVar = new SessionVariable();

        VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                "force_eager_agg_hint", new StringLiteral("sum:t1.a=push; count:*=nopush")));
        Assertions.assertEquals("sum:t1.a=push; count:*=nopush", sessionVar.forceEagerAggHint);
        Assertions.assertEquals(Action.PUSH, sessionVar.getForceEagerAggHintMap().get("sum:t1.a"));
        Assertions.assertEquals(Action.NOPUSH, sessionVar.getForceEagerAggHintMap().get("count:*"));

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Invalid force_eager_agg_hint",
                () -> VariableMgr.setVar(sessionVar, new SetVar(SetType.SESSION,
                        "force_eager_agg_hint", new StringLiteral("sum:t1.a=unknown"))));
        Assertions.assertEquals("sum:t1.a=push; count:*=nopush", sessionVar.forceEagerAggHint);
        Assertions.assertEquals(Action.PUSH, sessionVar.getForceEagerAggHintMap().get("sum:t1.a"));

        SessionVariable restored = new SessionVariable();
        restored.readFromJson("{\"force_eager_agg_hint\":\"sum:t2.b=no_push\"}");
        Assertions.assertEquals(Action.NOPUSH, restored.getForceEagerAggHintMap().get("sum:t2.b"));
    }

    @Test
    public void testSetVarInHint() {
        String sql = "insert into test_t1 select /*+ set_var(enable_nereids_dml_with_pipeline=false)*/ * from test_t1 where enable_nereids_dml_with_pipeline=true";
        new NereidsParser().parseSQL(sql);
        Assertions.assertEquals(false, connectContext.getSessionVariable().enableNereidsDmlWithPipeline);
    }

    @Test
    public void testHistoricalConcurrencyHintCleanup() throws Exception {
        SessionVariable original = connectContext.getSessionVariable();
        try {
            for (String variable : new String[] {SessionVariable.PARALLEL_PIPELINE_TASK_NUM,
                    SessionVariable.COLOCATE_MAX_PARALLEL_NUM, SessionVariable.MAX_SCANNERS_CONCURRENCY,
                    SessionVariable.MAX_FILE_SCANNERS_CONCURRENCY, SessionVariable.MIN_SCANNERS_CONCURRENCY,
                    SessionVariable.MIN_FILE_SCANNERS_CONCURRENCY, SessionVariable.PARALLEL_SCAN_MAX_SCANNERS_COUNT,
                    SessionVariable.SEND_BATCH_PARALLELISM, SessionVariable.LOAD_STREAM_PER_NODE}) {
                SessionVariable restored = new SessionVariable();
                restored.readFromJson("{\"" + variable + "\":2000}");
                connectContext.setSessionVariable(restored);

                executeNereidsSql("SELECT /*+ SET_VAR(" + variable + "=8) */ 1");
                Assertions.assertEquals(256, VariableMgr.getVarContext(variable).getField().getInt(restored), variable);
                Assertions.assertFalse(restored.getIsSingleSetVar());
                Assertions.assertTrue(restored.getSessionOriginValue().isEmpty());

                executeNereidsSql("SELECT 1");
                Assertions.assertEquals(256, VariableMgr.getVarContext(variable).getField().getInt(restored), variable);
                Assertions.assertTrue(restored.getSessionOriginValue().isEmpty());
            }
        } finally {
            connectContext.setSessionVariable(original);
        }
    }

    @Test
    public void testAiSessionVariableChecker() throws Exception {
        SessionVariable sv = new SessionVariable();

        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.EMBED_MAX_BATCH_SIZE,
                new IntLiteral(1)));
        Assertions.assertEquals(1, sv.embedMaxBatchSize);
        DdlException embedException = Assertions.assertThrows(DdlException.class,
                () -> VariableMgr.setVar(sv, new SetVar(SetType.SESSION,
                        SessionVariable.EMBED_MAX_BATCH_SIZE, new IntLiteral(0))));
        Assertions.assertTrue(embedException.getMessage().contains(SessionVariable.EMBED_MAX_BATCH_SIZE));
        Assertions.assertEquals(1, sv.embedMaxBatchSize);

        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.AI_CONTEXT_WINDOW_SIZE,
                new IntLiteral(1)));
        Assertions.assertEquals(1, sv.aiContextWindowSize);
        DdlException contextException = Assertions.assertThrows(DdlException.class,
                () -> VariableMgr.setVar(sv, new SetVar(SetType.SESSION,
                        SessionVariable.AI_CONTEXT_WINDOW_SIZE, new IntLiteral(-1))));
        Assertions.assertTrue(contextException.getMessage().contains(SessionVariable.AI_CONTEXT_WINDOW_SIZE));
        Assertions.assertEquals(1, sv.aiContextWindowSize);
    }

    @Test
    public void testMorValuePredicatePushdownEnabled() {
        SessionVariable sv = new SessionVariable();

        // default empty string — disabled for all tables
        Assertions.assertFalse(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));

        // wildcard enables all tables
        sv.enableMorValuePredicatePushdownTables = "*";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled(null, "tbl1"));

        // single table name without db — matches any database
        sv.enableMorValuePredicatePushdownTables = "tbl1";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db2", "tbl1"));
        Assertions.assertFalse(sv.isMorValuePredicatePushdownEnabled("db1", "tbl2"));

        // table name with db prefix — must match both
        sv.enableMorValuePredicatePushdownTables = "db1.tbl1";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));
        Assertions.assertFalse(sv.isMorValuePredicatePushdownEnabled("db2", "tbl1"));

        // multiple tables comma-separated
        sv.enableMorValuePredicatePushdownTables = "db1.tbl1,tbl2";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));
        Assertions.assertFalse(sv.isMorValuePredicatePushdownEnabled("db2", "tbl1"));
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db2", "tbl2"));

        // case-insensitive matching
        sv.enableMorValuePredicatePushdownTables = "DB1.TBL1";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));

        // whitespace handling
        sv.enableMorValuePredicatePushdownTables = " tbl1 , db2.tbl2 ";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db2", "tbl2"));
        Assertions.assertFalse(sv.isMorValuePredicatePushdownEnabled("db1", "tbl2"));

        // null dbName — matches table-only entries, not db-qualified entries
        sv.enableMorValuePredicatePushdownTables = "tbl1,db2.tbl2";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled(null, "tbl1"));
        Assertions.assertFalse(sv.isMorValuePredicatePushdownEnabled(null, "tbl2"));

        // consecutive commas / empty entries
        sv.enableMorValuePredicatePushdownTables = "tbl1,,tbl2";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl2"));

        // ctl.db.table format — matches on db and table components
        sv.enableMorValuePredicatePushdownTables = "ctl1.db1.tbl1";
        Assertions.assertTrue(sv.isMorValuePredicatePushdownEnabled("db1", "tbl1"));
        Assertions.assertFalse(sv.isMorValuePredicatePushdownEnabled("db2", "tbl1"));
    }

    @Test
    public void testEnableStrictConsistencyDmlDefaultsToFalseInCloudMode() {
        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(true);
            SessionVariable sv = new SessionVariable();
            // In cloud mode, enable_strict_consistency_dml should always return false
            // because store-compute separation has no multi-replica consistency concern.
            Assertions.assertFalse(sv.isEnableStrictConsistencyDml());
            // Even if the field is set to true, cloud mode overrides it.
            sv.enableStrictConsistencyDml = true;
            Assertions.assertFalse(sv.isEnableStrictConsistencyDml());
        }
    }

    @Test
    public void testEnableStrictConsistencyDmlDefaultsTrueInNonCloudMode() {
        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(false);
            SessionVariable sv = new SessionVariable();
            // In non-cloud mode, default is true (multi-replica consistency is needed).
            Assertions.assertTrue(sv.isEnableStrictConsistencyDml());
            // Users can disable it.
            sv.enableStrictConsistencyDml = false;
            Assertions.assertFalse(sv.isEnableStrictConsistencyDml());
        }
    }

    @Test
    public void testEnablePreloadExternalMetadata() throws DdlException {
        Assertions.assertFalse(sessionVariable.isEnablePreloadExternalMetadata());

        // Verify the new preload switch can be changed through the standard session variable path.
        VariableMgr.setVar(sessionVariable, new SetVar(SetType.SESSION,
                SessionVariable.ENABLE_PRELOAD_EXTERNAL_METADATA,
                new StringLiteral("true")));

        Assertions.assertTrue(sessionVariable.isEnablePreloadExternalMetadata());
    }

    @Test
    public void testAnnIndexMaxDistanceComputations() throws Exception {
        SessionVariable sv = new SessionVariable();
        String name = SessionVariable.ANN_INDEX_MAX_DISTANCE_COMPUTATIONS;
        Assertions.assertEquals(2_048_000L, sv.toThrift().getAnnIndexMaxDistanceComputations());

        for (long budget : new long[] {0, 9, 3_000_000_000L}) {
            VariableMgr.setVar(sv, new SetVar(SetType.SESSION, name, new IntLiteral(budget)));
            TQueryOptions options = sv.toThrift();
            Assertions.assertTrue(options.isSetAnnIndexMaxDistanceComputations());
            Assertions.assertEquals(budget, options.getAnnIndexMaxDistanceComputations());
        }
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> VariableMgr.setVar(sv, new SetVar(SetType.SESSION, name, new IntLiteral(-1))));
        Assertions.assertTrue(error.getMessage().contains(name + " should be greater than or equal to 0"));
        Assertions.assertEquals(3_000_000_000L, sv.annIndexMaxDistanceComputations);
    }

    @Test
    public void testAnnSessionVariableChecker() throws Exception {
        SessionVariable sv = new SessionVariable();

        // hnsw_ef_search: valid value accepted
        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.HNSW_EF_SEARCH,
                new IntLiteral(1)));
        Assertions.assertEquals(1, sv.hnswEFSearch);

        // hnsw_ef_search: zero rejected
        DdlException hnswException = Assertions.assertThrows(DdlException.class,
                () -> VariableMgr.setVar(sv, new SetVar(SetType.SESSION,
                        SessionVariable.HNSW_EF_SEARCH, new IntLiteral(0))));
        Assertions.assertTrue(hnswException.getMessage().contains("hnsw_ef_search must be >= 1"));
        Assertions.assertEquals(1, sv.hnswEFSearch);

        // By default both fixed-nlist and cluster-rows IVF indexes probe by ratio.
        Assertions.assertEquals(-1, sv.ivfNprobe);
        Assertions.assertEquals(0.05, sv.ivfNprobeRatio);

        // A positive value explicitly selects an absolute probe count.
        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.IVF_NPROBE,
                new IntLiteral(2)));
        Assertions.assertEquals(2, sv.ivfNprobe);

        // -1 restores ratio-based probing.
        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.IVF_NPROBE,
                new IntLiteral(-1)));
        Assertions.assertEquals(-1, sv.ivfNprobe);

        // Other nonpositive values are invalid.
        for (int invalid : new int[] {0, -2}) {
            DdlException nprobeException = Assertions.assertThrows(DdlException.class,
                    () -> VariableMgr.setVar(sv, new SetVar(SetType.SESSION,
                            SessionVariable.IVF_NPROBE, new IntLiteral(invalid))));
            Assertions.assertTrue(nprobeException.getMessage().contains("ivf_nprobe must be -1 or >= 1"));
            Assertions.assertEquals(-1, sv.ivfNprobe);
        }
    }

    @Test
    public void testSplitSettingsUseTheirOwnVariableCheckers() throws Exception {
        SessionVariable variable = new SessionVariable();
        Assertions.assertEquals(16, variable.getSplitPartitionBatchSize());
        Assertions.assertEquals(1024, variable.getSplitQueueCapacity());
        for (String name : new String[] {SessionVariable.SPLIT_BATCH_SIZE,
                SessionVariable.SPLIT_PARTITION_BATCH_SIZE, SessionVariable.SPLIT_QUEUE_CAPACITY,
                SessionVariable.FIRST_SPLIT_WAIT_TIMEOUT_MS}) {
            Field field = VariableMgr.getVarContext(name).getField();
            for (int value : new int[] {1, 9}) {
                VariableMgr.setVar(variable, new SetVar(SetType.SESSION, name, new IntLiteral(value)));
                Assertions.assertEquals(value, field.getLong(variable));
            }
            for (int value : new int[] {0, -1}) {
                DdlException failure = Assertions.assertThrows(DdlException.class,
                        () -> VariableMgr.setVar(variable, new SetVar(SetType.SESSION, name, new IntLiteral(value))));
                Assertions.assertTrue(failure.getMessage().contains(name + " value should greater than or equal 1"));
                Assertions.assertEquals(9, field.getLong(variable));
            }
        }
    }

    @Test
    public void testFirstSplitTimeoutIsForwardedToThePlanningFe() throws Exception {
        SessionVariable origin = new SessionVariable();
        Assertions.assertEquals(30000L, origin.getFirstSplitWaitTimeoutMs());
        VariableMgr.setVar(origin, new SetVar(SetType.SESSION, SessionVariable.FIRST_SPLIT_WAIT_TIMEOUT_MS,
                new IntLiteral(2500)));
        SessionVariable forwarded = new SessionVariable();
        forwarded.setForwardedSessionVariables(origin.getForwardVariables());
        Assertions.assertEquals(2500L, forwarded.getFirstSplitWaitTimeoutMs());
    }

    @Test
    public void testFileCacheQueryLimitBytesToThrift() throws Exception {
        SessionVariable variable = new SessionVariable();
        VariableMgr.setVar(variable, new SetVar(SetType.SESSION,
                SessionVariable.FILE_CACHE_QUERY_LIMIT_BYTES,
                new IntLiteral(262144)));

        TQueryOptions queryOptions = variable.toThrift();
        Assertions.assertTrue(queryOptions.isSetFileCacheQueryLimitBytes());
        Assertions.assertEquals(262144L, queryOptions.getFileCacheQueryLimitBytes());
    }

    @Test
    public void testScanFilterSelectivityVariables() {
        SessionVariable sv = new SessionVariable();

        // All three scan-filter optimizations default off (opt-in).
        Assertions.assertFalse(sv.isEnableScanConjunctReorder());
        Assertions.assertFalse(sv.isEnableScanSelectiveFilter());
        Assertions.assertFalse(sv.isEnableScanAdaptiveReorder());

        // Setters flip the values.
        sv.setEnableScanConjunctReorder(true);
        sv.setEnableScanSelectiveFilter(true);
        sv.setEnableScanAdaptiveReorder(true);
        Assertions.assertTrue(sv.isEnableScanConjunctReorder());
        Assertions.assertTrue(sv.isEnableScanSelectiveFilter());
        Assertions.assertTrue(sv.isEnableScanAdaptiveReorder());

        // toThrift carries the current values to the BE.
        TQueryOptions on = sv.toThrift();
        Assertions.assertTrue(on.isEnableScanConjunctReorder());
        Assertions.assertTrue(on.isEnableScanSelectiveFilter());
        Assertions.assertTrue(on.isEnableScanAdaptiveReorder());

        sv.setEnableScanConjunctReorder(false);
        sv.setEnableScanSelectiveFilter(false);
        sv.setEnableScanAdaptiveReorder(false);
        TQueryOptions off = sv.toThrift();
        Assertions.assertFalse(off.isEnableScanConjunctReorder());
        Assertions.assertFalse(off.isEnableScanSelectiveFilter());
        Assertions.assertFalse(off.isEnableScanAdaptiveReorder());
    }

    @Test
    public void testScanFilterSelectivityVariablesForward() {
        SessionVariable sv = new SessionVariable();
        Map<String, String> forwardVars = sv.getForwardVariables();
        Assertions.assertTrue(forwardVars.containsKey(SessionVariable.ENABLE_SCAN_CONJUNCT_REORDER));
        Assertions.assertTrue(forwardVars.containsKey(SessionVariable.ENABLE_SCAN_SELECTIVE_FILTER));
        Assertions.assertTrue(forwardVars.containsKey(SessionVariable.ENABLE_SCAN_ADAPTIVE_REORDER));

        forwardVars.put(SessionVariable.ENABLE_SCAN_CONJUNCT_REORDER, "false");
        sv.setForwardedSessionVariables(forwardVars);
        Assertions.assertFalse(sv.isEnableScanConjunctReorder());
    }

    @Test
    public void testCoordinatorThriftLimitPropagatesToBackends() {
        TQueryOptions queryOptions = new SessionVariable().toThrift();

        Assertions.assertTrue(queryOptions.isSetCoordinatorThriftMaxMessageSize());
        Assertions.assertEquals(Config.thrift_max_message_size,
                queryOptions.getCoordinatorThriftMaxMessageSize());
        Assertions.assertTrue(queryOptions.isSupportsExternalFileReportAck());
    }

    @Test
    public void testHyperscanFallbackPropagatesToBackends() throws Exception {
        SessionVariable variable = new SessionVariable();
        Assertions.assertTrue(variable.toThrift().isEnableHyperscanFallback());

        VariableMgr.setVar(variable, new SetVar(SetType.SESSION,
                SessionVariable.ENABLE_HYPERSCAN_FALLBACK, new StringLiteral("false")));

        Assertions.assertFalse(variable.toThrift().isEnableHyperscanFallback());
    }

    @Test
    public void testForwardPlanAndExecutionKnobs() {
        // A statement a non-master FE forwards (INSERT INTO ... SELECT, CTAS, ...) is
        // planned by the master in a fresh ConnectContext that is seeded from the
        // master's globals plus what getForwardVariables() sends. Every knob that
        // changes the plan shape or the executor's behaviour must travel, otherwise a
        // session-level SET is silently lost on the follower path and the master may
        // run a different plan than the same statement run on the master directly.
        String[] knobs = {
                SessionVariable.AGG_PHASE, SessionVariable.BROADCAST_RIGHT_TABLE_SCALE_FACTOR,
                SessionVariable.CTE_INLINE_MODE,
                SessionVariable.DISABLE_COLOCATE_PLAN, SessionVariable.DISABLE_JOIN_REORDER,
                SessionVariable.DISABLE_STREAMING_PREAGGREGATIONS, SessionVariable.DPHYPER_LIMIT,
                SessionVariable.ENABLE_BROADCAST_JOIN_FORCE_PASSTHROUGH,
                SessionVariable.ENABLE_BUCKET_SHUFFLE_JOIN, SessionVariable.ENABLE_COST_BASED_JOIN_REORDER,
                SessionVariable.ENABLE_CTE_MATERIALIZE, SessionVariable.ENABLE_DECOUPLED_RUNTIME_FILTER,
                SessionVariable.ENABLE_DISTINCT_STREAMING_AGGREGATION,
                SessionVariable.ENABLE_DISTINCT_STREAMING_AGG_FORCE_PASSTHROUGH,
                SessionVariable.ENABLE_DPHYP_OPTIMIZER, SessionVariable.ENABLE_LOCAL_EXCHANGE,
                SessionVariable.ENABLE_LOCAL_EXCHANGE_BEFORE_AGG,
                SessionVariable.ENABLE_LOCAL_EXCHANGE_BEFORE_STREAMING_AGG, SessionVariable.ENABLE_PARALLEL_OUTFILE,
                SessionVariable.ENABLE_PARTITION_TOPN, SessionVariable.ENABLE_PUSH_DOWN_NO_GROUP_AGG,
                SessionVariable.ENABLE_SHARED_EXCHANGE_SINK_BUFFER, SessionVariable.ENABLE_SQL_CACHE,
                SessionVariable.ENABLE_STREAMING_AGG_HASH_JOIN_FORCE_PASSTHROUGH,
                SessionVariable.EXCHANGE_MULTI_BLOCKS_BYTE_SIZE,
                SessionVariable.EXPAND_RUNTIME_FILTER_BY_INNER_JION, SessionVariable.FORCE_TO_LOCAL_SHUFFLE,
                SessionVariable.GLOBAL_PARTITION_TOPN_THRESHOLD, SessionVariable.IGNORE_RUNTIME_FILTER_IDS,
                SessionVariable.INLINE_CTE_REFERENCED_THRESHOLD,
                SessionVariable.LOCAL_EXCHANGE_FREE_BLOCKS_LIMIT,
                SessionVariable.LOW_MEMORY_MODE_BUFFER_LIMIT, SessionVariable.MAX_JOIN_NUMBER_BUSHY_TREE,
                SessionVariable.MAX_JOIN_NUMBER_OF_REORDER, SessionVariable.PARALLEL_EXCHANGE_INSTANCE_NUM,
                SessionVariable.PARALLEL_PREPARE_THRESHOLD,
                SessionVariable.SKEW_REWRITE_JOIN_SALT_EXPLODE_FACTOR,
                SessionVariable.SPILL_AGGREGATION_PARTITION_COUNT,
                SessionVariable.SPILL_HASH_JOIN_PARTITION_COUNT, SessionVariable.SPILL_MIN_REVOCABLE_MEM,
                SessionVariable.TOPN_FILTER_RATIO, SessionVariable.TOPN_OPT_LIMIT_THRESHOLD
        };
        SessionVariable follower = new SessionVariable();
        follower.setDisableJoinReorder(true);
        Map<String, String> vars = follower.getForwardVariables();
        for (String knob : knobs) {
            Assertions.assertTrue(vars.containsKey(knob), knob + " must be forwarded to the master");
        }
        Assertions.assertEquals("true", vars.get(SessionVariable.DISABLE_JOIN_REORDER));

        SessionVariable master = new SessionVariable();
        Assertions.assertFalse(master.isDisableJoinReorder());
        master.setForwardedSessionVariables(vars);
        Assertions.assertTrue(master.isDisableJoinReorder());
    }
}
