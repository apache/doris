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
import org.apache.doris.analysis.VariableExpr;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.commands.CreateDatabaseCommand;
import org.apache.doris.nereids.trees.plans.commands.SetOptionsCommand;
import org.apache.doris.nereids.trees.plans.commands.UnsetVariableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.SetVarOp;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.GlobalVarPersistInfo;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.utframe.UtFrameUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.apache.commons.io.FileUtils;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;
import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public class VariableMgrTest {
    private static String runningDir = "fe/mocked/VariableMgrTest/" + UUID.randomUUID().toString() + "/";
    private static ConnectContext ctx;

    @After
    public void tearDown() throws Exception {
        FileUtils.deleteDirectory(new File(runningDir));
    }

    @BeforeClass
    public static void setUp() throws Exception {
        UtFrameUtils.createDorisCluster(runningDir);
        ctx = UtFrameUtils.createDefaultCtx();
        String createDbStmtStr = "create database db1;";
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(createDbStmtStr);
        StmtExecutor stmtExecutor = new StmtExecutor(ctx, createDbStmtStr);
        if (logicalPlan instanceof CreateDatabaseCommand) {
            ((CreateDatabaseCommand) logicalPlan).run(ctx, stmtExecutor);
        }
    }

    @Test
    public void testGlobalVariablePersist() throws Exception {
        Config.edit_log_roll_num = 1;
        SetOptionsCommand stmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                "set global exec_mem_limit=5678", ctx);
        stmt.run(ctx, null);
        Assert.assertEquals(5678, VariableMgr.newSessionVariable().getMaxExecMemByte());
        // the session var is also changed.
        Assert.assertEquals(5678, ctx.getSessionVariable().getMaxExecMemByte());

        Config.edit_log_roll_num = 100;
        stmt = (SetOptionsCommand) UtFrameUtils.parseStmt("set global exec_mem_limit=7890", ctx);
        stmt.run(ctx, null);
        Assert.assertEquals(7890, VariableMgr.newSessionVariable().getMaxExecMemByte());

        // Get currentCatalog first
        Env currentEnv = Env.getCurrentEnv();
        // Save real ckptThreadId
        long ckptThreadId = currentEnv.getCheckpointer().getId();
        try {
            // set checkpointThreadId to current thread id, so that when do checkpoint manually here,
            // the Catalog.isCheckpointThread() will return true.
            Deencapsulation.setField(Env.class, "checkpointThreadId", Thread.currentThread().getId());
            currentEnv.getCheckpointer().doCheckpoint();
        } catch (Throwable e) {
            e.printStackTrace();
            Assert.fail(e.getMessage());
        } finally {
            // Restore the ckptThreadId
            Deencapsulation.setField(Env.class, "checkpointThreadId", ckptThreadId);
        }
        Assert.assertEquals(7890, VariableMgr.newSessionVariable().getMaxExecMemByte());
    }

    // query_audit_always_on: SET rejects every value that weakens query auditing, globally or for the session,
    // and leaves the variable as it was.
    @Test
    public void testAlwaysOnRejectsWeakerAuditVariables() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            for (String sql : new String[] {
                    "set global enable_audit_plugin = false",
                    "set enable_prepared_stmt_audit_log = false",
                    "set global enable_prepared_stmt_audit_log = false",
                    // Its default is false.
                    "set enable_prepared_stmt_audit_log = default",
                    "set global audit_plugin_max_sql_length = 100",
                    "set global audit_plugin_max_sql_length = -1",
                    "set global audit_plugin_max_insert_stmt_length = 100",
                    "set global audit_plugin_load_timeout = 10",
                    "set global audit_plugin_load_timeout = 1200",
                    "set global audit_plugin_max_batch_bytes = 1",
                    "set global audit_plugin_max_batch_interval_sec = 3600"}) {
                DdlException e = Assertions.assertThrows(DdlException.class, () -> runSet(sql), sql);
                Assertions.assertTrue(e.getDetailMessage().contains("because query_audit_always_on is enabled"),
                        sql + ": " + e.getMessage());
            }
            Assertions.assertTrue(GlobalVariable.enableAuditLoader);
            Assertions.assertFalse(VariableMgr.getDefaultSessionVariable().isEnablePreparedStmtAuditLog());
            Assertions.assertEquals(2097152, GlobalVariable.auditPluginMaxSqlLength);
            Assertions.assertEquals(Integer.MAX_VALUE, GlobalVariable.auditPluginMaxInsertStmtLength);
            Assertions.assertEquals(600, GlobalVariable.auditPluginLoadTimeoutS);
            Assertions.assertEquals(52428800L, GlobalVariable.auditPluginMaxBatchBytes);
            Assertions.assertEquals(60L, GlobalVariable.auditPluginMaxBatchInternalSec);
        });
    }

    // UNSET and the SET_VAR hint go through VariableMgr.setVar too.
    @Test
    public void testAlwaysOnRejectsUnsetAndSetVarHint() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            UnsetVariableCommand unset = (UnsetVariableCommand) UtFrameUtils.parseStmt(
                    "unset variable enable_prepared_stmt_audit_log", ctx);
            ctx.getState().reset();
            unset.run(ctx, null);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains("query_audit_always_on"),
                    ctx.getState().getErrorMessage());
            ctx.getState().reset();

            // A connection of its own: the hint marks the session for a per-statement revert.
            ConnectContext hintContext = new ConnectContext();
            SelectHintSetVar hint = new SelectHintSetVar("set_var",
                    ImmutableMap.of(SessionVariable.ENABLE_PREPARED_STMT_AUDIT_LOG, Optional.of("false")));
            org.apache.doris.nereids.exceptions.AnalysisException e = Assertions.assertThrows(
                    org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> hint.setVarOnceInSql(new StatementContext(hintContext, new OriginStatement("select 1", 0))));
            Assertions.assertTrue(e.getCause().getMessage().contains("query_audit_always_on"), e.getMessage());
        });
    }

    // A follower syncs a forwarded SET GLOBAL into its own copy through setVarForNonMasterFE, also after the master
    // rejected it, so the follower must reject the value as well.
    @Test
    public void testAlwaysOnFollowerKeepsValuesTheMasterRejects() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            for (String[] change : new String[][] {
                    {GlobalVariable.ENABLE_AUDIT_PLUGIN, "false"},
                    {GlobalVariable.AUDIT_PLUGIN_MAX_SQL_LENGTH, "100"},
                    {GlobalVariable.AUDIT_PLUGIN_MAX_BATCH_BYTES, "1"},
                    {SessionVariable.ENABLE_PREPARED_STMT_AUDIT_LOG, "false"}}) {
                DdlException e = Assertions.assertThrows(DdlException.class, () -> VariableMgr.setVarForNonMasterFE(
                        ctx.getSessionVariable(),
                        new SetVar(SetType.SESSION, change[0], new StringLiteral(change[1]))), change[0]);
                Assertions.assertTrue(e.getDetailMessage().contains("query_audit_always_on"), e.getMessage());
            }
            Assertions.assertTrue(GlobalVariable.enableAuditLoader);
            Assertions.assertEquals(2097152, GlobalVariable.auditPluginMaxSqlLength);
            Assertions.assertEquals(52428800L, GlobalVariable.auditPluginMaxBatchBytes);
        });
    }

    @Test
    public void testAlwaysOnAllowsStrongerAuditVariables() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            runSet("set global enable_audit_plugin = true");
            runSet("set enable_prepared_stmt_audit_log = true");
            Assertions.assertTrue(ctx.getSessionVariable().isEnablePreparedStmtAuditLog());
            runSet("set global enable_prepared_stmt_audit_log = true");
            Assertions.assertTrue(VariableMgr.getDefaultSessionVariable().isEnablePreparedStmtAuditLog());
            runSet("set global audit_plugin_max_sql_length = 4194304");
            Assertions.assertEquals(4194304, GlobalVariable.auditPluginMaxSqlLength);
            runSet("set global audit_plugin_load_timeout = default");
            Assertions.assertEquals(600, GlobalVariable.auditPluginLoadTimeoutS);
            runSet("set global audit_plugin_max_batch_bytes = 52428800");
            runSet("set global audit_plugin_max_batch_interval_sec = default");
            runSet("set global audit_plugin_max_insert_stmt_length = 2147483647");
        });
    }

    // UNSET ALL resets the other variables and keeps the ones whose default query_audit_always_on rejects.
    @Test
    public void testAlwaysOnUnsetAllKeepsRejectedDefaults() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            SessionVariable sessionVariable = VariableMgr.newSessionVariable();
            sessionVariable.enablePreparedStmtAuditLog = true;
            int defaultQueryTimeout = sessionVariable.getQueryTimeoutS();
            sessionVariable.setQueryTimeoutS(defaultQueryTimeout + 1);
            VariableMgr.setAllVarsToDefaultValue(sessionVariable, SetType.SESSION);
            Assertions.assertTrue(sessionVariable.isEnablePreparedStmtAuditLog());
            Assertions.assertEquals(defaultQueryTimeout, sessionVariable.getQueryTimeoutS());
        });
    }

    @Test
    public void testAuditVariablesFollowSetWhenAlwaysOnIsOff() throws Throwable {
        withAuditVariablesRestored(false, () -> {
            runSet("set global enable_audit_plugin = false");
            Assertions.assertFalse(GlobalVariable.enableAuditLoader);
            runSet("set enable_prepared_stmt_audit_log = default");
            Assertions.assertFalse(ctx.getSessionVariable().isEnablePreparedStmtAuditLog());
            runSet("set global audit_plugin_max_sql_length = 100");
            Assertions.assertEquals(100, GlobalVariable.auditPluginMaxSqlLength);
            runSet("set global audit_plugin_load_timeout = 1200");
            Assertions.assertEquals(1200, GlobalVariable.auditPluginLoadTimeoutS);
            runSet("set global audit_plugin_max_batch_bytes = 1");
            Assertions.assertEquals(1L, GlobalVariable.auditPluginMaxBatchBytes);
            SessionVariable sessionVariable = VariableMgr.newSessionVariable();
            sessionVariable.enablePreparedStmtAuditLog = true;
            VariableMgr.setAllVarsToDefaultValue(sessionVariable, SetType.SESSION);
            Assertions.assertFalse(sessionVariable.isEnablePreparedStmtAuditLog());
        });
    }

    // A master taking over rewrites the persisted global values query_audit_always_on does not allow, and logs each
    // rewrite for the followers to replay; allowed values stay, and nothing changes with the policy off.
    @Test
    public void testAlwaysOnRewritesPersistedGlobalValues() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            GlobalVariable.enableAuditLoader = false;
            VariableMgr.getDefaultSessionVariable().enablePreparedStmtAuditLog = false;
            GlobalVariable.auditPluginMaxSqlLength = 100;
            GlobalVariable.auditPluginMaxBatchBytes = 1;
            GlobalVariable.auditPluginLoadTimeoutS = 1200;

            List<String> auditNames = ImmutableList.of(GlobalVariable.ENABLE_AUDIT_PLUGIN,
                    SessionVariable.ENABLE_PREPARED_STMT_AUDIT_LOG, GlobalVariable.AUDIT_PLUGIN_MAX_SQL_LENGTH,
                    GlobalVariable.AUDIT_PLUGIN_MAX_BATCH_BYTES, GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT);
            ByteArrayOutputStream legacyBytes = new ByteArrayOutputStream();
            new GlobalVarPersistInfo(VariableMgr.getDefaultSessionVariable(), auditNames)
                    .write(new DataOutputStream(legacyBytes));

            Env env = Env.getCurrentEnv();
            EditLog editLog = env.getEditLog();
            EditLog spiedEditLog = Mockito.spy(editLog);
            Deencapsulation.setField(env, "editLog", spiedEditLog);
            try {
                VariableMgr.applyQueryAuditPolicyToGlobalValues();
            } finally {
                Deencapsulation.setField(env, "editLog", editLog);
            }

            Assertions.assertTrue(GlobalVariable.enableAuditLoader);
            Assertions.assertTrue(VariableMgr.newSessionVariable().isEnablePreparedStmtAuditLog());
            Assertions.assertEquals(2097152, GlobalVariable.auditPluginMaxSqlLength);
            Assertions.assertEquals(52428800L, GlobalVariable.auditPluginMaxBatchBytes);
            Assertions.assertEquals(600, GlobalVariable.auditPluginLoadTimeoutS);

            ArgumentCaptor<GlobalVarPersistInfo> logged = ArgumentCaptor.forClass(GlobalVarPersistInfo.class);
            Mockito.verify(spiedEditLog, Mockito.times(5)).logGlobalVariableV2(logged.capture());
            List<GlobalVarPersistInfo> normalized = Lists.newArrayList();
            for (GlobalVarPersistInfo info : logged.getAllValues()) {
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                info.write(new DataOutputStream(bytes));
                normalized.add(GlobalVarPersistInfo.read(
                        new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))));
            }

            VariableMgr.replayGlobalVariableV2(GlobalVarPersistInfo.read(
                    new DataInputStream(new ByteArrayInputStream(legacyBytes.toByteArray()))), false);
            Assertions.assertFalse(GlobalVariable.enableAuditLoader);
            Assertions.assertFalse(VariableMgr.newSessionVariable().enablePreparedStmtAuditLog);
            Assertions.assertEquals(100, GlobalVariable.auditPluginMaxSqlLength);
            Assertions.assertEquals(1200, GlobalVariable.auditPluginLoadTimeoutS);
            Assertions.assertEquals(600, QueryAuditPolicy.loadTimeoutS(GlobalVariable.auditPluginLoadTimeoutS));
            Assertions.assertTrue(QueryAuditPolicy.isAuditLoaderEnabled(GlobalVariable.enableAuditLoader));

            JSONObject replayed = new JSONObject();
            for (GlobalVarPersistInfo info : normalized) {
                VariableMgr.replayGlobalVariableV2(info, false);
                replayed.putAll((JSONObject) JSONValue.parse(info.getPersistJsonString()));
            }
            Assertions.assertEquals(ImmutableMap.of(GlobalVariable.ENABLE_AUDIT_PLUGIN, true,
                    SessionVariable.ENABLE_PREPARED_STMT_AUDIT_LOG, true,
                    GlobalVariable.AUDIT_PLUGIN_MAX_SQL_LENGTH, 2097152L,
                    GlobalVariable.AUDIT_PLUGIN_MAX_BATCH_BYTES, 52428800L,
                    GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, 600L), replayed);
            Assertions.assertTrue(GlobalVariable.enableAuditLoader);
            Assertions.assertEquals(600, GlobalVariable.auditPluginLoadTimeoutS);
            Assertions.assertEquals(2097152, GlobalVariable.auditPluginMaxSqlLength);
            SessionVariable receiving = new SessionVariable();
            Assertions.assertTrue(VariableMgr.applyReplayedAuditGlobal(receiving,
                    SessionVariable.ENABLE_PREPARED_STMT_AUDIT_LOG));
            Assertions.assertTrue(receiving.enablePreparedStmtAuditLog);
        });
        withAuditVariablesRestored(false, () -> {
            GlobalVariable.enableAuditLoader = false;
            VariableMgr.applyQueryAuditPolicyToGlobalValues();
            Assertions.assertFalse(GlobalVariable.enableAuditLoader);
            Assertions.assertFalse(VariableMgr.applyReplayedAuditGlobal(new SessionVariable(),
                    GlobalVariable.AUDIT_PLUGIN_MAX_SQL_LENGTH));
        });
    }

    @Test
    public void testForwardedAuditGlobalUsesReplayedValue() throws Throwable {
        withAuditVariablesRestored(false, () -> {
            String sql = "SET GLOBAL audit_plugin_max_sql_length = 65536";
            SetOptionsCommand statement = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
            statement.run(ctx, null);
            Assertions.assertEquals(65536, GlobalVariable.auditPluginMaxSqlLength);

            // The receiving FE's journal has already applied the master's successful change.
            Config.query_audit_always_on = true;
            SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
            forwarded.afterForwardToMaster(ctx);
            Assertions.assertEquals(65536, GlobalVariable.auditPluginMaxSqlLength);
            Assertions.assertEquals(2097152, QueryAuditPolicy.maxSqlLength(GlobalVariable.auditPluginMaxSqlLength));
        });
    }

    @Test
    public void testForwardedPreparedAuditGlobalUsesReplayedValue() throws Throwable {
        withAuditVariablesRestored(false, () -> {
            int originalTimeout = ctx.getSessionVariable().getQueryTimeoutS();
            try {
                for (String sql : new String[] {"SET GLOBAL enable_prepared_stmt_audit_log = false",
                        "SET GLOBAL enable_prepared_stmt_audit_log = false, query_timeout = 42"}) {
                    Config.query_audit_always_on = false;
                    runSet(sql);
                    Config.query_audit_always_on = true;
                    ctx.getSessionVariable().enablePreparedStmtAuditLog = true;
                    ((SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx)).afterForwardToMaster(ctx);
                    Assertions.assertFalse(ctx.getSessionVariable().enablePreparedStmtAuditLog);
                }
            } finally {
                runSet("SET query_timeout = " + originalTimeout);
            }
        });
    }

    @Test
    public void testForwardedCompoundSetRestoresReplayedPreparedAuditGlobal() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            boolean originalProfile = VariableMgr.getDefaultSessionVariable().enableProfile();
            try {
                runSet("SET GLOBAL enable_profile = false");
                String sql = "SET GLOBAL enable_prepared_stmt_audit_log = IF(@@GLOBAL.enable_profile, false, true),"
                        + " GLOBAL enable_profile = true";
                runSet(sql);
                Assertions.assertTrue(ctx.getSessionVariable().enablePreparedStmtAuditLog);

                ctx.getSessionVariable().enablePreparedStmtAuditLog = false;
                SetOptionsCommand follower = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
                follower.afterForwardToMaster(ctx);
                Assertions.assertTrue(ctx.getSessionVariable().enablePreparedStmtAuditLog);
            } finally {
                runSet("SET GLOBAL enable_profile = " + originalProfile);
            }
        });
    }

    @Test
    public void testForwardedCompoundSetKeepsAssignmentOrder() throws Throwable {
        withAuditVariablesRestored(false, () -> {
            String sql = "SET GLOBAL audit_plugin_max_sql_length = 4096, GLOBAL audit_plugin_max_sql_length = 8192";
            SetOptionsCommand statement = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
            statement.run(ctx, null);
            Assertions.assertEquals(8192, GlobalVariable.auditPluginMaxSqlLength);

            SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
            List<SetVarOp> globalOps = forwarded.getSetVarOps();
            SetVarOp sessionOp = Mockito.mock(SetVarOp.class);
            Mockito.doAnswer(invocation -> {
                Assertions.assertEquals(4096, GlobalVariable.auditPluginMaxSqlLength);
                return null;
            }).when(sessionOp).afterForwardToMaster(ctx);
            new SetOptionsCommand(ImmutableList.of(globalOps.get(0), sessionOp, globalOps.get(1)))
                    .afterForwardToMaster(ctx);
            Mockito.verify(sessionOp).afterForwardToMaster(ctx);
            Assertions.assertEquals(8192, GlobalVariable.auditPluginMaxSqlLength);
        });
    }

    @Test
    public void testForwardedCompoundSetKeepsJournaledAuditGlobal() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            String sql = "SET GLOBAL audit_plugin_max_sql_length = "
                    + "IF(@@global.audit_plugin_max_sql_length = 2097152, 4194304, 6291456), "
                    + "enable_profile = IF(@@global.audit_plugin_max_sql_length = 6291456, true, false)";
            boolean originalProfile = ctx.getSessionVariable().enableProfile();
            try {
                GlobalVariable.auditPluginMaxSqlLength = 2097152;
                SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
                runSet(sql);
                Assertions.assertEquals(4194304, GlobalVariable.auditPluginMaxSqlLength);

                // Preserve the release callback's post-replay expression evaluation while protecting the journal.
                Assertions.assertFalse(ctx.getSessionVariable().enableProfile());
                ctx.getSessionVariable().enableProfile = false;
                forwarded.afterForwardToMaster(ctx);
                Assertions.assertEquals(4194304, GlobalVariable.auditPluginMaxSqlLength);
                Assertions.assertTrue(ctx.getSessionVariable().enableProfile());
            } finally {
                ctx.getSessionVariable().enableProfile = originalProfile;
            }
        });
    }

    @Test
    public void testForwardedCompoundSetReadsEarlierAuditAssignments() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            int originalTimeout = ctx.getSessionVariable().getQueryTimeoutS();
            try {
                String sql = "SET GLOBAL audit_plugin_max_sql_length = 4194304, "
                        + "query_timeout = IF(@@global.audit_plugin_max_sql_length = 4194304, 42, 43), "
                        + "GLOBAL audit_plugin_max_sql_length = 8388608";
                runSet(sql);
                Assertions.assertEquals(42, ctx.getSessionVariable().getQueryTimeoutS());
                Assertions.assertEquals(8388608, GlobalVariable.auditPluginMaxSqlLength);

                runSet("SET query_timeout = 90");
                SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
                forwarded.afterForwardToMaster(ctx);
                Assertions.assertEquals(42, ctx.getSessionVariable().getQueryTimeoutS());
                Assertions.assertEquals(8388608, GlobalVariable.auditPluginMaxSqlLength);
            } finally {
                runSet("SET query_timeout = " + originalTimeout);
            }
        });
    }

    @Test
    public void testForwardedCompoundSetReadsReplayedUnassignedAuditGlobal() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            int originalTimeout = ctx.getSessionVariable().getQueryTimeoutS();
            boolean originalProfile = VariableMgr.getDefaultSessionVariable().enableProfile();
            try {
                String sql = "SET query_timeout = IF(@@global.audit_plugin_max_sql_length = 4194304, 42, 43), "
                        + "GLOBAL enable_profile = true";
                GlobalVariable.auditPluginMaxSqlLength = 2097152;
                SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);

                GlobalVariable.auditPluginMaxSqlLength = 4194304;
                runSet(sql);
                Assertions.assertEquals(42, ctx.getSessionVariable().getQueryTimeoutS());
                runSet("SET query_timeout = 90");
                forwarded.afterForwardToMaster(ctx);
                Assertions.assertEquals(42, ctx.getSessionVariable().getQueryTimeoutS());
            } finally {
                runSet("SET GLOBAL enable_profile = " + originalProfile);
                runSet("SET query_timeout = " + originalTimeout);
            }
        });
    }

    @Test
    public void testForwardedCompoundSetUsesReplayedGlobalsBeforeItsAssignments() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            int originalTimeout = ctx.getSessionVariable().getQueryTimeoutS();
            boolean originalProfile = VariableMgr.getDefaultSessionVariable().enableProfile();
            try {
                String sql = "SET query_timeout = IF(@@GLOBAL.audit_plugin_max_sql_length = 2097152"
                        + " AND @@GLOBAL.enable_profile, 43, 42), "
                        + "GLOBAL audit_plugin_max_sql_length = 4194304, GLOBAL enable_profile = true";
                GlobalVariable.auditPluginMaxSqlLength = 2097152;
                runSet("SET GLOBAL enable_profile = false");
                SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
                runSet(sql);
                Assertions.assertEquals(42, ctx.getSessionVariable().getQueryTimeoutS());

                runSet("SET query_timeout = 90");
                forwarded.afterForwardToMaster(ctx);
                Assertions.assertEquals(42, ctx.getSessionVariable().getQueryTimeoutS());
                Assertions.assertEquals(4194304, GlobalVariable.auditPluginMaxSqlLength);
            } finally {
                runSet("SET GLOBAL enable_profile = " + originalProfile);
                runSet("SET query_timeout = " + originalTimeout);
            }
        });
    }

    @Test
    public void testForwardedCompoundSetRejectsInvalidReevaluatedAuditValue() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            int originalTimeout = ctx.getSessionVariable().getQueryTimeoutS();
            try {
                String sql = "SET GLOBAL enable_audit_plugin = "
                        + "IF(@@GLOBAL.audit_plugin_max_sql_length = 2097152, 'ON', 'invalid'), "
                        + "GLOBAL audit_plugin_max_sql_length = 4194304, query_timeout = 42";
                GlobalVariable.auditPluginMaxSqlLength = 2097152;
                runSet(sql);
                Assertions.assertEquals(42, ctx.getSessionVariable().getQueryTimeoutS());

                runSet("SET query_timeout = 90");
                SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
                DdlException error = Assertions.assertThrows(DdlException.class,
                        () -> forwarded.afterForwardToMaster(ctx));
                Assertions.assertTrue(error.getMessage().contains("invalid"), error.getMessage());
                Assertions.assertEquals(90, ctx.getSessionVariable().getQueryTimeoutS());
            } finally {
                runSet("SET query_timeout = " + originalTimeout);
            }
        });
    }

    @Test
    public void testForwardedCompoundSetKeepsAcceptedAuditSessionValue() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            boolean originalProfile = VariableMgr.getDefaultSessionVariable().enableProfile();
            String originalJoinMethod = ctx.getSessionVariable().getPreferJoinMethod();
            try {
                runSet("SET GLOBAL enable_profile = true");
                String sql = "SET enable_prepared_stmt_audit_log = @@GLOBAL.enable_profile,"
                        + " prefer_join_method = IF(@@enable_prepared_stmt_audit_log = @@GLOBAL.enable_profile,"
                        + " 'shuffle', 'invalid fixture method'), GLOBAL enable_profile = false";
                runSet(sql);
                Assertions.assertFalse(VariableMgr.getDefaultSessionVariable().enableProfile());
                Assertions.assertTrue(ctx.getSessionVariable().enablePreparedStmtAuditLog);
                Assertions.assertEquals("shuffle", ctx.getSessionVariable().getPreferJoinMethod());

                ctx.getSessionVariable().enablePreparedStmtAuditLog = false;
                ctx.getSessionVariable().setPreferJoinMethod("broadcast");
                SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx);
                forwarded.afterForwardToMaster(ctx);
                Assertions.assertTrue(ctx.getSessionVariable().enablePreparedStmtAuditLog);
                Assertions.assertEquals("shuffle", ctx.getSessionVariable().getPreferJoinMethod());
            } finally {
                runSet("SET GLOBAL enable_profile = " + originalProfile);
                ctx.getSessionVariable().setPreferJoinMethod(originalJoinMethod);
            }
        });
    }

    // A renamed variable would silently lose its protection: every name the policy protects must resolve.
    @Test
    public void testQueryAuditPolicyNamesAreVariables() {
        for (String name : QueryAuditPolicy.protectedVariableNames()) {
            VariableMgr.VarContext ctx = VariableMgr.getVarContext(name);
            Assertions.assertNotNull(ctx, name);
            Assertions.assertEquals(name, ctx.getField().getAnnotation(VariableMgr.VarAttr.class).name());
        }
    }

    private void runSet(String sql) throws Exception {
        ((SetOptionsCommand) UtFrameUtils.parseStmt(sql, ctx)).run(ctx, null);
    }

    // Runs body with query_audit_always_on set as given, then restores it and every audit variable body may change.
    private void withAuditVariablesRestored(boolean alwaysOn, Executable body) throws Throwable {
        boolean originalAlwaysOn = Config.query_audit_always_on;
        boolean enableAuditLoader = GlobalVariable.enableAuditLoader;
        int maxSqlLength = GlobalVariable.auditPluginMaxSqlLength;
        int maxInsertStmtLength = GlobalVariable.auditPluginMaxInsertStmtLength;
        int loadTimeoutS = GlobalVariable.auditPluginLoadTimeoutS;
        long maxBatchBytes = GlobalVariable.auditPluginMaxBatchBytes;
        long maxBatchIntervalSec = GlobalVariable.auditPluginMaxBatchInternalSec;
        boolean globalPreparedAudit = VariableMgr.getDefaultSessionVariable().enablePreparedStmtAuditLog;
        boolean sessionPreparedAudit = ctx.getSessionVariable().enablePreparedStmtAuditLog;
        try {
            Config.query_audit_always_on = alwaysOn;
            body.execute();
        } finally {
            Config.query_audit_always_on = originalAlwaysOn;
            GlobalVariable.enableAuditLoader = enableAuditLoader;
            GlobalVariable.auditPluginMaxSqlLength = maxSqlLength;
            GlobalVariable.auditPluginMaxInsertStmtLength = maxInsertStmtLength;
            GlobalVariable.auditPluginLoadTimeoutS = loadTimeoutS;
            GlobalVariable.auditPluginMaxBatchBytes = maxBatchBytes;
            GlobalVariable.auditPluginMaxBatchInternalSec = maxBatchIntervalSec;
            VariableMgr.getDefaultSessionVariable().enablePreparedStmtAuditLog = globalPreparedAudit;
            ctx.getSessionVariable().enablePreparedStmtAuditLog = sessionPreparedAudit;
        }
    }

    @Test
    public void testGlobalSpillVariablesPersistNormalizedValues() throws Exception {
        String[][] samples = {
                {SessionVariable.SPILL_AGGREGATION_SINK_MEM_LIMIT_BYTES, "68719476736", "4294967296"},
                {SessionVariable.SPILL_HASH_JOIN_PARTITION_COUNT, "64", "32"},
                {SessionVariable.SPILL_AGGREGATION_PARTITION_COUNT, "1", "2"},
                {SessionVariable.SPILL_REPARTITION_MAX_DEPTH, "256", "128"},
                {SessionVariable.SPILL_BUFFER_SIZE_BYTES, "1024", "1048576"},
                {SessionVariable.SPILL_SORT_MERGE_MEM_LIMIT_BYTES, "8589934592", "4294967296"}
        };
        for (String[] sample : samples) {
            String name = sample[0];
            String originalGlobal = VariableMgr.getVarContext(name).getField()
                    .get(VariableMgr.getDefaultSessionVariable()).toString();
            String originalSession = VariableMgr.getVarContext(name).getField()
                    .get(ctx.getSessionVariable()).toString();
            try {
                SetOptionsCommand stmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                        "set global " + name + "=" + sample[1], ctx);
                stmt.run(ctx, null);
                Assertions.assertEquals(sample[2], VariableMgr.getVarContext(name).getField()
                        .get(VariableMgr.newSessionVariable()).toString());
                Assertions.assertEquals(sample[2], VariableMgr.getVarContext(name).getField()
                        .get(ctx.getSessionVariable()).toString());

                GlobalVarPersistInfo info = new GlobalVarPersistInfo(
                        VariableMgr.getDefaultSessionVariable(), Lists.newArrayList(name));
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                info.write(new DataOutputStream(bytes));
                GlobalVarPersistInfo restored = GlobalVarPersistInfo.read(
                        new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
                SessionVariable fromLog = new SessionVariable();
                fromLog.readFromJson(restored.getPersistJsonString());
                Assertions.assertEquals(sample[2], VariableMgr.getVarContext(name).getField().get(fromLog).toString());
            } finally {
                VariableMgr.setVar(ctx.getSessionVariable(),
                        new SetVar(SetType.GLOBAL, name, new StringLiteral(originalGlobal)));
                VariableMgr.setVar(ctx.getSessionVariable(),
                        new SetVar(SetType.SESSION, name, new StringLiteral(originalSession)));
            }
        }
    }

    @Test(expected = DdlException.class)
    public void testReadOnly() throws DdlException {
        // Set global variable
        SetVar setVar = new SetVar(SetType.SESSION, "version_comment", null);
        VariableMgr.setVar(null, setVar);
        Assert.fail("No exception throws.");
    }

    @Test
    public void testDynamicPartitionDropProtectionIsGlobalOnly() throws Exception {
        try {
            VariableMgr.setGlobalSessionVariableForImage(
                    SessionVariable.ENABLE_DYNAMIC_PARTITION_DROP_PROTECTION, "false");
            Assertions.assertFalse(VariableMgr.isDynamicPartitionDropProtectionEnabled());

            SetOptionsCommand sessionStmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                    "set enable_dynamic_partition_drop_protection=true", ctx);
            Assertions.assertThrows(DdlException.class, () -> sessionStmt.run(ctx, null));

            VariableMgr.setGlobalSessionVariableForImage(
                    SessionVariable.ENABLE_DYNAMIC_PARTITION_DROP_PROTECTION, "true");
            Assertions.assertTrue(VariableMgr.isDynamicPartitionDropProtectionEnabled());
            Assertions.assertTrue(VariableMgr.newSessionVariable().isEnableDynamicPartitionDropProtection());

            SetOptionsCommand globalStmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                    "set global enable_dynamic_partition_drop_protection=false", ctx);
            globalStmt.run(ctx, null);
            Assertions.assertFalse(VariableMgr.isDynamicPartitionDropProtectionEnabled());
        } finally {
            VariableMgr.setGlobalSessionVariableForImage(
                    SessionVariable.ENABLE_DYNAMIC_PARTITION_DROP_PROTECTION, "false");
        }
    }

    @Test
    public void testAuthenticationPolicyIsTheReadOnlyMysqlDefault() throws Exception {
        SessionVariable sessionVariable = new SessionVariable();
        VariableExpr variableExpr = new VariableExpr(GlobalVariable.AUTHENTICATION_POLICY);
        VariableMgr.fillValue(sessionVariable, variableExpr);
        Assertions.assertEquals("*,,", VariableMgr.getValue(sessionVariable, variableExpr));

        SetVar setVar = new SetVar(SetType.GLOBAL, GlobalVariable.AUTHENTICATION_POLICY, new StringLiteral("*,"));
        Assertions.assertThrows(DdlException.class, () -> VariableMgr.setVar(sessionVariable, setVar));
    }

    @Test
    public void testVariableCallback() throws Exception {
        SetOptionsCommand stmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                "set session_context='trace_id:123'", ctx);
        stmt.run(ctx, null);
        Assert.assertEquals("123", ctx.traceId());
    }

    @Test
    public void testSetGlobalDefault() throws Exception {
        // Set global variable with default value
        SetOptionsCommand stmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                "set global enable_profile = default", ctx);
        stmt.run(ctx, null);
        SessionVariable defaultSessionVar = new SessionVariable();
        Assert.assertEquals(defaultSessionVar.enableProfile(), VariableMgr.newSessionVariable().enableProfile());
    }

    @Test
    public void testFileCacheQueryLimitPercentDefaultAndBounds() throws Exception {
        SessionVariable sessionVariable = ctx.getSessionVariable();
        int originalValue = sessionVariable.fileCacheQueryLimitPercent;
        int maxPercent = Config.file_cache_query_limit_max_percent;
        try {
            Assertions.assertEquals("-1", VariableMgr.getDefaultValue(
                    SessionVariable.FILE_CACHE_QUERY_LIMIT_PERCENT));

            int regularPercent = Math.min(10, maxPercent);
            runSet("set file_cache_query_limit_percent = " + regularPercent);
            Assertions.assertEquals(regularPercent, sessionVariable.fileCacheQueryLimitPercent);

            runSet("set file_cache_query_limit_percent = default");
            Assertions.assertEquals(-1, sessionVariable.fileCacheQueryLimitPercent);

            runSet("set file_cache_query_limit_percent = -1");
            Assertions.assertEquals(-1, sessionVariable.fileCacheQueryLimitPercent);

            runSet("set file_cache_query_limit_percent = 1");
            Assertions.assertEquals(1, sessionVariable.fileCacheQueryLimitPercent);
            runSet("set file_cache_query_limit_percent = " + maxPercent);
            Assertions.assertEquals(maxPercent, sessionVariable.fileCacheQueryLimitPercent);

            for (int invalidValue : new int[] {-2, 0, maxPercent + 1}) {
                Assertions.assertThrows(DdlException.class,
                        () -> runSet("set file_cache_query_limit_percent = " + invalidValue));
                Assertions.assertEquals(maxPercent, sessionVariable.fileCacheQueryLimitPercent);
            }
        } finally {
            sessionVariable.fileCacheQueryLimitPercent = originalValue;
        }
    }

    @Test
    public void testEnableNereidsDistributePlannerAfterUpgrade() {
        SessionVariable defaultSessionVariable = VariableMgr.getDefaultSessionVariable();
        boolean originalValue = defaultSessionVariable.isEnableNereidsDistributePlanner();
        boolean originalEnableSqlCache = defaultSessionVariable.isEnableSqlCache();
        boolean originalAnsiBehavior = GlobalVariable.enable_ansi_query_organization_behavior;
        boolean originalTypeCoercionBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        int originalVersion = GlobalVariable.variableVersion;
        try {
            defaultSessionVariable.setEnableNereidsDistributePlanner(false);
            GlobalVariable.variableVersion = GlobalVariable.VARIABLE_VERSION_300;

            VariableMgr.forceUpdateVariables();

            Assert.assertTrue(VariableMgr.newSessionVariable().isEnableNereidsDistributePlanner());
            Assert.assertEquals(GlobalVariable.CURRENT_VARIABLE_VERSION, GlobalVariable.variableVersion);
        } finally {
            defaultSessionVariable.setEnableNereidsDistributePlanner(originalValue);
            defaultSessionVariable.setEnableSqlCache(originalEnableSqlCache);
            GlobalVariable.enable_ansi_query_organization_behavior = originalAnsiBehavior;
            GlobalVariable.enableNewTypeCoercionBehavior = originalTypeCoercionBehavior;
            GlobalVariable.variableVersion = originalVersion;
        }
    }

    @Test
    public void testIvfNprobeDefaultsAfterUpgrade() {
        SessionVariable defaults = VariableMgr.getDefaultSessionVariable();
        int originalVersion = GlobalVariable.variableVersion;
        int originalNprobe = defaults.ivfNprobe;
        double originalRatio = defaults.ivfNprobeRatio;
        try {
            GlobalVariable.variableVersion = GlobalVariable.VARIABLE_VERSION_400;
            defaults.ivfNprobe = 32;
            defaults.ivfNprobeRatio = 0.0;

            VariableMgr.forceUpdateVariables();

            Assertions.assertEquals(GlobalVariable.CURRENT_VARIABLE_VERSION, GlobalVariable.variableVersion);
            Assertions.assertEquals(-1, VariableMgr.newSessionVariable().ivfNprobe);
            Assertions.assertEquals(0.05, VariableMgr.newSessionVariable().ivfNprobeRatio);
        } finally {
            defaults.ivfNprobe = originalNprobe;
            defaults.ivfNprobeRatio = originalRatio;
            GlobalVariable.variableVersion = originalVersion;
        }
    }

    @Test
    public void testIvfNprobeUpgradePreservesCustomRatio() {
        SessionVariable defaults = VariableMgr.getDefaultSessionVariable();
        int originalVersion = GlobalVariable.variableVersion;
        int originalNprobe = defaults.ivfNprobe;
        double originalRatio = defaults.ivfNprobeRatio;
        try {
            GlobalVariable.variableVersion = GlobalVariable.VARIABLE_VERSION_400;
            defaults.ivfNprobe = 32;
            defaults.ivfNprobeRatio = 0.2;

            VariableMgr.forceUpdateVariables();

            Assertions.assertEquals(-1, VariableMgr.newSessionVariable().ivfNprobe);
            Assertions.assertEquals(0.2, VariableMgr.newSessionVariable().ivfNprobeRatio);
        } finally {
            defaults.ivfNprobe = originalNprobe;
            defaults.ivfNprobeRatio = originalRatio;
            GlobalVariable.variableVersion = originalVersion;
        }
    }

    @Test
    public void testAutoCommitConvert() throws Exception {
        // boolean var with ConvertBoolToLongMethod annotation
        VariableExpr desc = new VariableExpr("autocommit");
        SessionVariable var = new SessionVariable();
        VariableMgr.fillValue(var, desc);
        Assert.assertTrue(desc.getLiteralExpr() instanceof IntLiteral);
        Assert.assertEquals(Type.BIGINT, desc.getType());

        // normal boolean var
        desc = new VariableExpr("enable_bucket_shuffle_join");
        VariableMgr.fillValue(var, desc);
        Assert.assertTrue(desc.getLiteralExpr() instanceof BoolLiteral);
        Assert.assertEquals(Type.BOOLEAN, desc.getType());
    }

    // @@auto_commit's type should be BIGINT
    @Test
    public void testAutoCommitType() throws AnalysisException {
        // Old planner
        SessionVariable sv = new SessionVariable();
        VariableExpr desc = new VariableExpr(SessionVariable.AUTO_COMMIT);
        VariableMgr.fillValue(sv, desc);
        Assert.assertEquals(Type.BIGINT, desc.getType());
        // Nereids
        sv = new SessionVariable();
        String name = SessionVariable.AUTO_COMMIT;
        SetType setType = SetType.SESSION;
        Literal l = VariableMgr.getLiteral(sv, name, setType);
        Assert.assertEquals(BigIntType.INSTANCE, l.getDataType());
    }

    @Test
    public void testDebugVariantVariablesOnlyForTesting() throws Exception {
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        try {
            for (String name : new String[] {SessionVariable.DEBUG_VARIANT_MAX_SUBCOLUMNS_COUNT,
                    SessionVariable.DEBUG_VARIANT_ENABLE_TYPED_PATHS_TO_SPARSE,
                    SessionVariable.DEBUG_VARIANT_MAX_SPARSE_COLUMN_STATISTICS_SIZE,
                    SessionVariable.DEBUG_VARIANT_DOC_HASH_SHARD_COUNT,
                    SessionVariable.DEBUG_VARIANT_ENABLE_DOC_MODE,
                    SessionVariable.DEBUG_VARIANT_DOC_MATERIALIZATION_MIN_ROWS,
                    SessionVariable.DEBUG_VARIANT_ENABLE_NESTED_GROUP}) {
                Assertions.assertTrue(VariableMgr.dump(SetType.SESSION, new SessionVariable(), null).stream()
                        .noneMatch(row -> row.get(0).equals(name)), name);

                SessionVariable sessionVariable = new SessionVariable();
                String defaultValue = sessionVariable.getForwardVariables().get(name);
                Config.enable_debug_points = false;
                for (SetType setType : new SetType[] {SetType.SESSION, SetType.GLOBAL}) {
                    SetVar setVar = new SetVar(setType, name, new StringLiteral("1"));
                    DdlException e = Assertions.assertThrows(DdlException.class,
                            () -> VariableMgr.setVar(sessionVariable, setVar));
                    Assertions.assertTrue(e.getMessage().contains("only for testing"), e.getMessage());
                }
                Assertions.assertEquals(defaultValue, sessionVariable.getForwardVariables().get(name));
                Assertions.assertEquals(defaultValue, VariableMgr.newSessionVariable().getForwardVariables().get(name));

                // A statement forwarded by another FE carries the value of its session
                SessionVariable forwarded = new SessionVariable();
                forwarded.setForwardedSessionVariables(ImmutableMap.of(name, "1"));
                String value = forwarded.getForwardVariables().get(name);
                Assertions.assertNotEquals(defaultValue, value, name);

                Config.enable_debug_points = true;
                VariableMgr.setVar(sessionVariable, new SetVar(SetType.SESSION, name, new StringLiteral("1")));
                Assertions.assertEquals(value, sessionVariable.getForwardVariables().get(name));
            }
        } finally {
            Config.enable_debug_points = originalEnableDebugPoints;
        }
    }

    @Test
    public void testPersistedDebugVariantVariableDroppedOnReplay() throws Exception {
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = false;
            // A value set by SET GLOBAL while debug points were enabled
            SessionVariable persisted = new SessionVariable();
            persisted.defaultVariantEnableDocMode = true;
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            new GlobalVarPersistInfo(persisted, Lists.newArrayList(SessionVariable.DEBUG_VARIANT_ENABLE_DOC_MODE))
                    .write(new DataOutputStream(bytes));
            GlobalVarPersistInfo info = GlobalVarPersistInfo.read(
                    new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));

            VariableMgr.replayGlobalVariableV2(info, false);
            Assertions.assertFalse(VariableMgr.newSessionVariable().defaultVariantEnableDocMode);
        } finally {
            Config.enable_debug_points = originalEnableDebugPoints;
        }
    }

    @Test
    public void testOldDefaultVariantNamesIgnored() throws Exception {
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        try {
            // Values stored under the old default_variant_* names, such as a SET GLOBAL before the upgrade or the
            // built-in subcolumn count 0 of 3.1, no longer reach a session, from an image or from an edit log.
            String oldValues = "{\"default_variant_enable_doc_mode\":true,\"default_variant_max_subcolumns_count\":0}";
            SessionVariable builtIn = new SessionVariable();
            SessionVariable fromImage = new SessionVariable();
            fromImage.readFromJson(oldValues);
            Assertions.assertEquals(builtIn.defaultVariantEnableDocMode, fromImage.defaultVariantEnableDocMode);
            Assertions.assertEquals(builtIn.defaultVariantMaxSubcolumnsCount,
                    fromImage.defaultVariantMaxSubcolumnsCount);

            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            Text.writeString(new DataOutputStream(bytes), oldValues);
            GlobalVarPersistInfo info = GlobalVarPersistInfo.read(
                    new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
            VariableMgr.replayGlobalVariableV2(info, false);
            Assertions.assertEquals(builtIn.defaultVariantEnableDocMode,
                    VariableMgr.newSessionVariable().defaultVariantEnableDocMode);
            Assertions.assertEquals(builtIn.defaultVariantMaxSubcolumnsCount,
                    VariableMgr.newSessionVariable().defaultVariantMaxSubcolumnsCount);

            // Setting an old name fails like any unknown variable
            for (boolean enableDebugPoints : new boolean[] {false, true}) {
                Config.enable_debug_points = enableDebugPoints;
                SetVar setVar = new SetVar(SetType.SESSION, "default_variant_enable_doc_mode",
                        new StringLiteral("true"));
                DdlException e = Assertions.assertThrows(DdlException.class,
                        () -> VariableMgr.setVar(new SessionVariable(), setVar));
                Assertions.assertTrue(e.getMessage().contains("Unknown system variable"), e.getMessage());
            }
        } finally {
            Config.enable_debug_points = originalEnableDebugPoints;
        }
    }

    @Test
    public void testCheckSqlConvertorFeatures() throws DdlException {
        // set wrong var
        SetVar setVar = new SetVar(SetType.SESSION, SessionVariable.ENABLE_SQL_CONVERTOR_FEATURES,
                new StringLiteral("wrong"));
        SessionVariable var = new SessionVariable();
        try {
            VariableMgr.setVar(var, setVar);
        } catch (DdlException e) {
            Assert.assertTrue(e.getMessage().contains("Unknown sql convertor feature: wrong"));
        }

        // set one var
        Assert.assertEquals(new String[] {""}, var.getSqlConvertorFeatures());
        setVar = new SetVar(SetType.SESSION, SessionVariable.ENABLE_SQL_CONVERTOR_FEATURES,
                new StringLiteral("ctas"));
        VariableMgr.setVar(var, setVar);
        Assert.assertEquals(new String[] {"ctas"}, var.getSqlConvertorFeatures());

        // set multiple var
        setVar = new SetVar(SetType.SESSION, SessionVariable.ENABLE_SQL_CONVERTOR_FEATURES,
                new StringLiteral("ctas,delete_all_comment"));
        VariableMgr.setVar(var, setVar);
        Assert.assertEquals(new String[] {"ctas", "delete_all_comment"}, var.getSqlConvertorFeatures());

        // set to empty
        setVar = new SetVar(SetType.SESSION, SessionVariable.ENABLE_SQL_CONVERTOR_FEATURES,
                new StringLiteral(""));
        VariableMgr.setVar(var, setVar);
        Assert.assertEquals(new String[] {""}, var.getSqlConvertorFeatures());
    }

    @Test
    public void testAdaptiveBatchSizeDefaultsToThrift() {
        SessionVariable var = new SessionVariable();
        TQueryOptions options = var.toThrift();

        Assert.assertEquals(8160, var.batchSize);
        Assert.assertEquals(8160, options.getBatchSize());
        Assert.assertEquals(8388608L, options.getPreferredBlockSizeBytes());
    }

    @Test
    public void testLocalExchangeBeforeAggToThrift() throws Exception {
        SessionVariable var = new SessionVariable();
        Assert.assertTrue(var.enableLocalExchangeBeforeAgg);
        Assert.assertTrue(var.toThrift().isEnableLocalExchangeBeforeAgg());

        VariableMgr.setVar(var, new SetVar(SetType.SESSION,
                SessionVariable.ENABLE_LOCAL_EXCHANGE_BEFORE_AGG, new StringLiteral("false")));
        Assert.assertFalse(var.enableLocalExchangeBeforeAgg);
        Assert.assertFalse(var.toThrift().isEnableLocalExchangeBeforeAgg());
    }

    @Test
    public void testAdaptiveBatchSizeSessionVariables() throws Exception {
        SessionVariable var = new SessionVariable();

        VariableMgr.setVar(var, new SetVar(SetType.SESSION, SessionVariable.BATCH_SIZE,
                new StringLiteral("12345")));
        VariableMgr.setVar(var, new SetVar(SetType.SESSION, SessionVariable.PREFERRED_BLOCK_SIZE_BYTES,
                new StringLiteral("1048576")));

        TQueryOptions options = var.toThrift();
        Assert.assertEquals(12345, var.batchSize);
        Assert.assertEquals(1048576L, var.preferredBlockSizeBytes);
        Assert.assertEquals(12345, options.getBatchSize());
        Assert.assertEquals(1048576L, options.getPreferredBlockSizeBytes());
    }

    @Test
    public void testAdaptiveBatchSizeRejectsTinyNonZeroBytes() {
        SessionVariable var = new SessionVariable();
        DdlException exception = Assert.assertThrows(DdlException.class, () -> VariableMgr.setVar(var,
                new SetVar(SetType.SESSION, SessionVariable.PREFERRED_BLOCK_SIZE_BYTES,
                        new StringLiteral("1"))));
        Assert.assertTrue(exception.getMessage().contains("preferred_block_size_bytes"));
    }

    @Test
    public void testAdaptiveBatchSizeRejectsZeroByteValues() {
        SessionVariable var = new SessionVariable();

        DdlException blockSizeException = Assert.assertThrows(DdlException.class, () -> VariableMgr.setVar(var,
                new SetVar(SetType.SESSION, SessionVariable.PREFERRED_BLOCK_SIZE_BYTES,
                        new StringLiteral("0"))));
        Assert.assertTrue(blockSizeException.getMessage().contains("preferred_block_size_bytes"));
    }

    @Test
    public void testVariantV2IsNotSessionVariable() {
        SessionVariable var = new SessionVariable();

        DdlException exception = Assert.assertThrows(DdlException.class, () -> VariableMgr.setVar(var,
                new SetVar(SetType.SESSION, "enable_variant_v2", new StringLiteral("true"))));
        Assert.assertTrue(exception.getMessage().contains("Unknown system variable"));
    }
}
