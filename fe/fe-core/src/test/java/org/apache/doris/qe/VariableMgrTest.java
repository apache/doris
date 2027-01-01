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
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.analysis.VariableExpr;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.JournalCursor;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.load.routineload.RoutineLoadJob;
import org.apache.doris.load.routineload.kafka.KafkaRoutineLoadJob;
import org.apache.doris.master.Checkpoint;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.ComputeSignatureHelper;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.commands.SetOptionsCommand;
import org.apache.doris.nereids.trees.plans.commands.UnsetVariableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.SetVarOp;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.GlobalVarPersistInfo;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.Storage;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.utframe.TestWithFeService;
import org.apache.doris.utframe.UtFrameUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

public class VariableMgrTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("db1");
    }

    @Test
    public void testGlobalVariablePersist() throws Throwable {
        SetOptionsCommand stmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                "set global exec_mem_limit=7890", connectContext);
        stmt.run(connectContext, null);
        Assertions.assertEquals(7890, VariableMgr.newSessionVariable().getMaxExecMemByte());
        // the session var is also changed.
        Assertions.assertEquals(7890, connectContext.getSessionVariable().getMaxExecMemByte());

        doCheckpoint("{\"exec_mem_limit\":5678}");
        Assertions.assertEquals(7890, VariableMgr.newSessionVariable().getMaxExecMemByte());
    }

    // The variables of GlobalVariable are static fields, so the FE has only one copy of them. A checkpoint reads older
    // values from the last image and the finished part of the edit log, and must not write them to that copy.
    @Test
    public void testCheckpointKeepsGlobalVariables() throws Throwable {
        withAuditVariablesRestored(false, () -> {
            runSet("set global enable_audit_plugin = true");
            runSet("set global audit_plugin_max_sql_length = 2000");

            doCheckpoint("{\"enable_audit_plugin\":false}", "{\"audit_plugin_max_sql_length\":1000}");
            Assertions.assertTrue(GlobalVariable.enableAuditLoader);
            Assertions.assertEquals(2000, GlobalVariable.auditPluginMaxSqlLength);
        });
    }

    // The new image has the values of the last image and the replayed edit log, or the built-in value of a variable that
    // is in neither, but no value that the FE was given later.
    @Test
    public void testCheckpointWritesReplayedGlobalVariables() throws Throwable {
        withAuditVariablesRestored(false, () -> {
            String version = GlobalVariable.version;
            String initConnect = GlobalVariable.initConnect;
            long passwordPolicy = GlobalVariable.validatePasswordPolicy;
            try {
                GlobalVariable.enableAuditLoader = true;
                GlobalVariable.auditPluginMaxSqlLength = 2000;
                GlobalVariable.initConnect = "set enable_profile = true";

                Pair<JSONObject, JSONObject> newImage = checkpointVariables(
                        "{\"variable_version\":300,\"enable_audit_plugin\":false,\"audit_plugin_max_sql_length\":500,"
                                + "\"validate_password_policy\":2}",
                        "{\"audit_plugin_max_sql_length\":1000}",
                        // A session variable: SET GLOBAL logs the new default for the sessions.
                        "{\"exec_mem_limit\":5678}",
                        // Replay ignores a value that is not allowed.
                        "{\"validate_password_policy\":1}",
                        // SET GLOBAL logs this variable, but it is not part of an image.
                        "{\"version\":\"5.7.1\"}");

                Assertions.assertEquals(5678L, newImage.first.get(SessionVariable.EXEC_MEM_LIMIT));
                JSONObject globalVariables = newImage.second;
                Assertions.assertEquals(ImmutableSet.copyOf(GlobalVariable.getPersistentGlobalVarNames()),
                        globalVariables.keySet());
                Assertions.assertEquals(300L, globalVariables.get(GlobalVariable.VARIABLE_VERSION));
                Assertions.assertEquals(false, globalVariables.get(GlobalVariable.ENABLE_AUDIT_PLUGIN));
                Assertions.assertEquals(1000L, globalVariables.get(GlobalVariable.AUDIT_PLUGIN_MAX_SQL_LENGTH));
                Assertions.assertEquals(2L, globalVariables.get(GlobalVariable.VALIDATE_PASSWORD_POLICY));
                Assertions.assertEquals("", globalVariables.get(GlobalVariable.INIT_CONNECT));

                Assertions.assertTrue(GlobalVariable.enableAuditLoader);
                Assertions.assertEquals(2000, GlobalVariable.auditPluginMaxSqlLength);
                Assertions.assertEquals(passwordPolicy, GlobalVariable.validatePasswordPolicy);
                Assertions.assertEquals("set enable_profile = true", GlobalVariable.initConnect);
                Assertions.assertEquals(version, GlobalVariable.version);
                Assertions.assertEquals(GlobalVariable.CURRENT_VARIABLE_VERSION, GlobalVariable.variableVersion);
            } finally {
                GlobalVariable.version = version;
                GlobalVariable.initConnect = initConnect;
                GlobalVariable.validatePasswordPolicy = passwordPolicy;
                GlobalVariable.variableVersion = GlobalVariable.CURRENT_VARIABLE_VERSION;
            }
        });
    }

    // Images from before variable_version count as version 0, which makes the next master run the variable updates of an
    // upgrade. Only an FE that starts from such an image takes the 0, not one that makes a checkpoint of it.
    @Test
    public void testImageWithoutVariableVersion() throws Throwable {
        try {
            Assertions.assertEquals(0L, checkpointVariables("{}").second.get(GlobalVariable.VARIABLE_VERSION));
            Assertions.assertEquals(GlobalVariable.CURRENT_VARIABLE_VERSION, GlobalVariable.variableVersion);

            VariableMgr.read(imageOf("{}"));
            Assertions.assertEquals(GlobalVariable.VARIABLE_VERSION_0, GlobalVariable.variableVersion);
        } finally {
            GlobalVariable.variableVersion = GlobalVariable.CURRENT_VARIABLE_VERSION;
        }
    }

    // The FE goes on working during a checkpoint. Its other threads see the live values, and a SET GLOBAL of theirs
    // changes these, but not the new image, which ends at an earlier place of the edit log.
    @Test
    public void testSetGlobalDuringCheckpoint() throws Throwable {
        withAuditVariablesRestored(false, () -> {
            GlobalVariable.auditPluginMaxSqlLength = 500;
            JSONObject globalVariables = checkpointVariables(() -> {
                Assertions.assertEquals(500, GlobalVariable.auditPluginMaxSqlLength);
                onAnotherThread(() -> {
                    VariableMgr.setVar(new SessionVariable(), new SetVar(SetType.GLOBAL,
                            GlobalVariable.AUDIT_PLUGIN_MAX_SQL_LENGTH, new IntLiteral(2000)));
                    return null;
                });
                Assertions.assertEquals(2000, GlobalVariable.auditPluginMaxSqlLength);
            }, "{}", "{\"audit_plugin_max_sql_length\":1000}").second;

            Assertions.assertEquals(1000L, globalVariables.get(GlobalVariable.AUDIT_PLUGIN_MAX_SQL_LENGTH));
            Assertions.assertEquals(2000, GlobalVariable.auditPluginMaxSqlLength);
        });
    }

    // A checkpoint analyzes stored statements again, such as those of materialized views and routine load jobs. What
    // was valid when it was stored may not be valid under the value that the variable has now, so the analyzer needs
    // the one that the checkpoint has read. As long as it has read none, the live one is the best guess.
    @Test
    public void testCheckpointAnalyzesUnderTheValueItHasRead() throws Throwable {
        String on = "{\"enable_new_type_coercion_behavior\":true}";
        List<DataType> typesIfOn = Collections.nCopies(6, DecimalV3Type.createDecimalV3Type(38, 2));
        List<DataType> typesIfOff = Collections.nCopies(6, DoubleType.INSTANCE);
        boolean live = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            GlobalVariable.enableNewTypeCoercionBehavior = false;
            runAsCheckpointThread(() -> {
                VariableMgr.createDefaultSessionVariableForCkpt();
                try {
                    Assertions.assertEquals(typesIfOff, commonTypes());
                    // An image from before the variable.
                    VariableMgr.read(imageOf("{}"));
                    Assertions.assertEquals(typesIfOff, commonTypes());
                    VariableMgr.replayGlobalVariableV2(logged(on), false);
                    Assertions.assertEquals(typesIfOn, commonTypes());
                    Assertions.assertEquals(typesIfOff, onAnotherThread(VariableMgrTest::commonTypes));
                } finally {
                    VariableMgr.destroyDefaultSessionVariableForCkpt();
                }

                // The next checkpoint starts from the beginning.
                VariableMgr.createDefaultSessionVariableForCkpt();
                try {
                    Assertions.assertEquals(typesIfOff, commonTypes());
                    VariableMgr.read(imageOf(on));
                    Assertions.assertEquals(typesIfOn, commonTypes());
                } finally {
                    VariableMgr.destroyDefaultSessionVariableForCkpt();
                }
            });
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = live;
        }
    }

    // A routine load job whose statement is not valid any more is cancelled when it is read. An FE that starts from the
    // new image would have the job like that.
    @Test
    public void testCheckpointKeepsRoutineLoadJob() throws Throwable {
        createTable("create table db1.arrays (k int, a array<string>) distributed by hash(k) buckets 1 "
                + "properties ('replication_num' = '1')");
        Database db = Env.getServingEnv().getInternalCatalog().getDbOrDdlException("db1");
        RoutineLoadJob job = new KafkaRoutineLoadJob(1L, "job1", db.getId(),
                db.getTableOrDdlException("arrays").getId(), "127.0.0.1:9092", "topic1", UserIdentity.ADMIN);
        // A string and an array have a common type only if enable_new_type_coercion_behavior is on.
        job.setOrigStmt(new OriginStatement("create routine load db1.job1 on arrays "
                + "columns (k, x, a = if(x = '', '[]', split_by_string(x, ','))) "
                + "from kafka ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 'topic1')", 0));
        ByteArrayOutputStream stored = new ByteArrayOutputStream();
        job.write(new DataOutputStream(stored));

        boolean live = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            GlobalVariable.enableNewTypeCoercionBehavior = false;
            checkpointVariables(() -> {
                Env.getCurrentInternalCatalog().unprotectCreateDb(db);
                RoutineLoadJob read = RoutineLoadJob.read(
                        new DataInputStream(new ByteArrayInputStream(stored.toByteArray())));
                Assertions.assertEquals(RoutineLoadJob.JobState.NEED_SCHEDULE, read.getState());
            }, "{\"enable_new_type_coercion_behavior\":true}");
        } finally {
            Env.destroyCheckpoint();
            GlobalVariable.enableNewTypeCoercionBehavior = live;
        }
    }

    // The common type of LARGEINT and DECIMALV3(10, 2), from each place of the analyzer that depends on
    // enable_new_type_coercion_behavior: DECIMALV3(38, 2) if it is on, DOUBLE if it is off.
    private static List<DataType> commonTypes() {
        DataType largeInt = LargeIntType.INSTANCE;
        DataType decimal = DecimalV3Type.createDecimalV3Type(10, 2);
        Expression left = new SlotReference("a", largeInt);
        Expression right = new SlotReference("b", decimal);
        FunctionSignature twoOfOneType = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(new AnyDataType(0), new AnyDataType(0));
        return ImmutableList.of(
                TypeCoercionUtils.processComparisonPredicate(new EqualTo(left, right)).child(0).getDataType(),
                TypeCoercionUtils.findWiderTypeForTwoByVariable(left, right, false, true).get(),
                TypeCoercionUtils.findWiderTypeForTwoByVariable(largeInt, decimal, false, true).get(),
                TypeCoercionUtils.findWiderCommonTypeByVariable(ImmutableList.of(largeInt, decimal), false, true).get(),
                ComputeSignatureHelper.implementAnyDataTypeWithIndex(twoOfOneType, ImmutableList.of(left, right))
                        .getArgType(0),
                LogicalSetOperation.getAssignmentCompatibleType(largeInt, decimal));
    }

    private static <T> T onAnotherThread(Callable<T> body) throws Exception {
        FutureTask<T> task = new FutureTask<>(body);
        new Thread(task).start();
        return task.get(1, TimeUnit.MINUTES);
    }

    // Runs a checkpoint of the FE that finds these values of SET GLOBAL in the finished part of the edit log.
    private static void doCheckpoint(String... loggedValues) throws Throwable {
        Env env = Env.getServingEnv();
        long lastImage = new Storage(env.getImageDir()).getLatestImageSeq();
        Queue<Pair<Long, JournalEntity>> journals = new ArrayDeque<>();
        for (String values : loggedValues) {
            JournalEntity journal = new JournalEntity();
            journal.setOpCode(OperationType.OP_GLOBAL_VARIABLE_V2);
            journal.setData(logged(values));
            journals.add(Pair.of(lastImage + 1 + journals.size(), journal));
        }
        long lastJournal = lastImage + journals.size();
        EditLog editLog = Mockito.mock(EditLog.class);
        JournalCursor cursor = Mockito.mock(JournalCursor.class);
        Mockito.when(editLog.getFinalizedJournalId()).thenReturn(lastJournal);
        Mockito.when(editLog.read(lastImage + 1, lastJournal)).thenReturn(cursor);
        Mockito.when(cursor.next()).thenAnswer(invocation -> journals.poll());

        boolean httpReady = env.isHttpReady();
        boolean ignoreMemory = Config.force_do_metadata_checkpoint;
        runAsCheckpointThread(() -> {
            try {
                // Without these two doCheckpoint() may return at once: the FE of a unit test has no HTTP server.
                env.setHttpReady(true);
                Config.force_do_metadata_checkpoint = true;
                new Checkpoint(editLog).doCheckpoint();
            } finally {
                env.setHttpReady(httpReady);
                Config.force_do_metadata_checkpoint = ignoreMemory;
            }
        });
        Assertions.assertEquals(lastJournal, new Storage(env.getImageDir()).getLatestImageSeq());
    }

    // Makes this thread the one for which Env.isCheckpointThread() is true.
    private static void runAsCheckpointThread(Executable body) throws Throwable {
        Checkpoint checkpointer = Env.getServingEnv().getCheckpointer();
        // The thread of the checkpointer needs this lock for a checkpoint, so it stays out until it has its id back.
        synchronized (checkpointer) {
            try {
                Deencapsulation.setField(Env.class, "checkpointThreadId", Thread.currentThread().getId());
                body.execute();
            } finally {
                Deencapsulation.setField(Env.class, "checkpointThreadId", checkpointer.getId());
            }
        }
    }

    private static Pair<JSONObject, JSONObject> checkpointVariables(String lastImage, String... loggedValues)
            throws Throwable {
        return checkpointVariables(() -> { }, lastImage, loggedValues);
    }

    // Does with the variables what a checkpoint does: loads the last image, replays the edit log, and writes a new
    // image. Returns the session variables and the global variables of the new image. Everything is in the JSON that
    // images and the edit log store.
    private static Pair<JSONObject, JSONObject> checkpointVariables(Executable beforeWrite, String lastImage,
            String... loggedValues) throws Throwable {
        ByteArrayOutputStream newImage = new ByteArrayOutputStream();
        runAsCheckpointThread(() -> {
            VariableMgr.createDefaultSessionVariableForCkpt();
            try {
                VariableMgr.read(imageOf(lastImage));
                for (String values : loggedValues) {
                    VariableMgr.replayGlobalVariableV2(logged(values), false);
                }
                beforeWrite.execute();
                VariableMgr.write(new DataOutputStream(newImage));
            } finally {
                VariableMgr.destroyDefaultSessionVariableForCkpt();
            }
        });
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(newImage.toByteArray()));
        JSONObject sessionVariables = (JSONObject) JSONValue.parse(Text.readString(in));
        return Pair.of(sessionVariables, (JSONObject) JSONValue.parse(Text.readString(in)));
    }

    private static GlobalVarPersistInfo logged(String globalVariables) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Text.writeString(new DataOutputStream(bytes), globalVariables);
        return GlobalVarPersistInfo.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }

    // The part of an image that VariableMgr reads, with these global variables and no session variables.
    private static DataInputStream imageOf(String globalVariables) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        Text.writeString(out, "{}");
        Text.writeString(out, globalVariables);
        return new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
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
                    "unset variable enable_prepared_stmt_audit_log", connectContext);
            connectContext.getState().reset();
            unset.run(connectContext, null);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
            Assertions.assertTrue(connectContext.getState().getErrorMessage().contains("query_audit_always_on"),
                    connectContext.getState().getErrorMessage());
            connectContext.getState().reset();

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
                        connectContext.getSessionVariable(),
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
            Assertions.assertTrue(connectContext.getSessionVariable().isEnablePreparedStmtAuditLog());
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
            Assertions.assertFalse(connectContext.getSessionVariable().isEnablePreparedStmtAuditLog());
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

            List<String> auditNames = List.of(GlobalVariable.ENABLE_AUDIT_PLUGIN,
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
            Assertions.assertEquals(600, QueryAuditPolicy.loadTimeoutS());
            Assertions.assertTrue(QueryAuditPolicy.isAuditLoaderEnabled());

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
            SetOptionsCommand statement = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, connectContext);
            statement.run(connectContext, null);
            Assertions.assertEquals(65536, GlobalVariable.auditPluginMaxSqlLength);

            // The receiving FE's journal has already applied the master's successful change.
            Config.query_audit_always_on = true;
            SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, connectContext);
            forwarded.afterForwardToMaster(connectContext);
            Assertions.assertEquals(65536, GlobalVariable.auditPluginMaxSqlLength);
            Assertions.assertEquals(2097152, QueryAuditPolicy.maxSqlLength());
        });
    }

    @Test
    public void testForwardedCompoundSetKeepsAssignmentOrder() throws Throwable {
        withAuditVariablesRestored(false, () -> {
            String sql = "SET GLOBAL audit_plugin_max_sql_length = 4096, GLOBAL audit_plugin_max_sql_length = 8192";
            SetOptionsCommand statement = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, connectContext);
            statement.run(connectContext, null);
            Assertions.assertEquals(8192, GlobalVariable.auditPluginMaxSqlLength);

            SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, connectContext);
            List<SetVarOp> globalOps = forwarded.getSetVarOps();
            SetVarOp sessionOp = Mockito.mock(SetVarOp.class);
            Mockito.doAnswer(invocation -> {
                Assertions.assertEquals(4096, GlobalVariable.auditPluginMaxSqlLength);
                return null;
            }).when(sessionOp).afterForwardToMaster(connectContext);
            new SetOptionsCommand(List.of(globalOps.get(0), sessionOp, globalOps.get(1)))
                    .afterForwardToMaster(connectContext);
            Mockito.verify(sessionOp).afterForwardToMaster(connectContext);
            Assertions.assertEquals(8192, GlobalVariable.auditPluginMaxSqlLength);
        });
    }

    @Test
    public void testForwardedCompoundSetKeepsAcceptedAuditSessionValue() throws Throwable {
        withAuditVariablesRestored(true, () -> {
            boolean originalProfile = VariableMgr.getDefaultSessionVariable().enableProfile();
            String originalJoinMethod = connectContext.getSessionVariable().getPreferJoinMethod();
            try {
                runSet("SET GLOBAL enable_profile = true");
                String sql = "SET enable_prepared_stmt_audit_log = @@GLOBAL.enable_profile,"
                        + " prefer_join_method = IF(@@enable_prepared_stmt_audit_log = @@GLOBAL.enable_profile,"
                        + " 'shuffle', 'invalid fixture method'), GLOBAL enable_profile = false";
                runSet(sql);
                Assertions.assertFalse(VariableMgr.getDefaultSessionVariable().enableProfile());
                Assertions.assertTrue(connectContext.getSessionVariable().enablePreparedStmtAuditLog);
                Assertions.assertEquals("shuffle", connectContext.getSessionVariable().getPreferJoinMethod());

                connectContext.getSessionVariable().enablePreparedStmtAuditLog = false;
                SetOptionsCommand forwarded = (SetOptionsCommand) UtFrameUtils.parseStmt(sql, connectContext);
                forwarded.afterForwardToMaster(connectContext);
                Assertions.assertTrue(connectContext.getSessionVariable().enablePreparedStmtAuditLog);
                Assertions.assertEquals("shuffle", connectContext.getSessionVariable().getPreferJoinMethod());
            } finally {
                runSet("SET GLOBAL enable_profile = " + originalProfile);
                connectContext.getSessionVariable().setPreferJoinMethod(originalJoinMethod);
            }
        });
    }

    // A renamed variable would silently lose its protection: every name the policy protects must resolve.
    @Test
    public void testQueryAuditPolicyNamesAreVariables() {
        for (String name : QueryAuditPolicy.protectedVariableNames()) {
            VariableMgr.VarContext ctx = VariableMgr.getVarContext(name);
            Assertions.assertNotNull(ctx, name);
            Assertions.assertEquals(name, ctx.getField().getAnnotation(VarAttrDef.VarAttr.class).name());
        }
    }

    private void runSet(String sql) throws Exception {
        ((SetOptionsCommand) UtFrameUtils.parseStmt(sql, connectContext)).run(connectContext, null);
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
        boolean sessionPreparedAudit = connectContext.getSessionVariable().enablePreparedStmtAuditLog;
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
            connectContext.getSessionVariable().enablePreparedStmtAuditLog = sessionPreparedAudit;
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
                    .get(connectContext.getSessionVariable()).toString();
            try {
                SetOptionsCommand stmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                        "set global " + name + "=" + sample[1], connectContext);
                stmt.run(connectContext, null);
                Assertions.assertEquals(sample[2], VariableMgr.getVarContext(name).getField()
                        .get(VariableMgr.newSessionVariable()).toString());
                Assertions.assertEquals(sample[2], VariableMgr.getVarContext(name).getField()
                        .get(connectContext.getSessionVariable()).toString());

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
                VariableMgr.setVar(connectContext.getSessionVariable(),
                        new SetVar(SetType.GLOBAL, name, new StringLiteral(originalGlobal)));
                VariableMgr.setVar(connectContext.getSessionVariable(),
                        new SetVar(SetType.SESSION, name, new StringLiteral(originalSession)));
            }
        }
    }

    @Test
    public void testReadOnly() {
        // Set global variable
        SetVar setVar = new SetVar(SetType.SESSION, "version_comment", null);
        Assertions.assertThrows(DdlException.class, () -> VariableMgr.setVar(null, setVar));
    }

    @ParameterizedTest
    @ValueSource(longs = {9223372036854776L, Long.MAX_VALUE})
    public void testAuditIntervalRejectsMillisecondOverflow(long seconds) throws Exception {
        // The first value is one second above the largest exact millisecond conversion.
        // Long.MAX_VALUE seconds wraps to -1000 ms and would flush every pending record.
        long original = GlobalVariable.auditPluginMaxBatchInternalSec;
        try {
            DdlException error = Assertions.assertThrows(DdlException.class, () -> setAuditInterval(seconds));
            Assertions.assertTrue(error.getMessage().contains(GlobalVariable.AUDIT_PLUGIN_MAX_BATCH_INTERVAL_SEC));
            Assertions.assertEquals(original, GlobalVariable.auditPluginMaxBatchInternalSec);
        } finally {
            setAuditInterval(original);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 9223372036854775L})
    public void testAuditIntervalAcceptsValidBoundaries(long seconds) throws Exception {
        // Preserve zero's immediate-flush meaning and accept the last nonoverflowing second.
        // Only SET GLOBAL is needed; no audit table or loaded rows are required.
        long original = GlobalVariable.auditPluginMaxBatchInternalSec;
        try {
            setAuditInterval(seconds);
            Assertions.assertEquals(seconds, GlobalVariable.auditPluginMaxBatchInternalSec);
        } finally {
            setAuditInterval(original);
        }
    }

    private void setAuditInterval(long seconds) throws DdlException {
        VariableMgr.setVar(connectContext.getSessionVariable(), new SetVar(SetType.GLOBAL,
                GlobalVariable.AUDIT_PLUGIN_MAX_BATCH_INTERVAL_SEC, new StringLiteral(Long.toString(seconds))));
    }

    @Test
    public void testDynamicPartitionDropProtectionIsGlobalOnly() throws Exception {
        try {
            VariableMgr.setGlobalSessionVariableForImage(
                    SessionVariable.ENABLE_DYNAMIC_PARTITION_DROP_PROTECTION, "false");
            Assertions.assertFalse(VariableMgr.isDynamicPartitionDropProtectionEnabled());

            SetOptionsCommand sessionStmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                    "set enable_dynamic_partition_drop_protection=true", connectContext);
            Assertions.assertThrows(DdlException.class, () -> sessionStmt.run(connectContext, null));

            VariableMgr.setGlobalSessionVariableForImage(
                    SessionVariable.ENABLE_DYNAMIC_PARTITION_DROP_PROTECTION, "true");
            Assertions.assertTrue(VariableMgr.isDynamicPartitionDropProtectionEnabled());
            Assertions.assertTrue(VariableMgr.newSessionVariable().isEnableDynamicPartitionDropProtection());

            SetOptionsCommand globalStmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                    "set global enable_dynamic_partition_drop_protection=false", connectContext);
            globalStmt.run(connectContext, null);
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
                "set session_context='trace_id:123'", connectContext);
        stmt.run(connectContext, null);
        Assertions.assertEquals("123", connectContext.traceId());
    }

    @Test
    public void testSetGlobalDefault() throws Exception {
        // Set global variable with default value
        SetOptionsCommand stmt = (SetOptionsCommand) UtFrameUtils.parseStmt(
                "set global enable_profile = default", connectContext);
        stmt.run(connectContext, null);
        SessionVariable defaultSessionVar = new SessionVariable();
        Assertions.assertEquals(defaultSessionVar.enableProfile(), VariableMgr.newSessionVariable().enableProfile());
    }

    @Test
    public void testFileCacheQueryLimitPercentDefaultAndBounds() throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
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
    public void testVariableVersionAfterUpgrade() {
        SessionVariable defaultSessionVariable = VariableMgr.getDefaultSessionVariable();
        boolean originalEnableSqlCache = defaultSessionVariable.isEnableSqlCache();
        boolean originalAnsiBehavior = GlobalVariable.enable_ansi_query_organization_behavior;
        boolean originalTypeCoercionBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        int originalVersion = GlobalVariable.variableVersion;
        try {
            GlobalVariable.variableVersion = GlobalVariable.VARIABLE_VERSION_300;

            VariableMgr.forceUpdateVariables();

            Assertions.assertEquals(GlobalVariable.CURRENT_VARIABLE_VERSION, GlobalVariable.variableVersion);
        } finally {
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
        Assertions.assertTrue(desc.getLiteralExpr() instanceof IntLiteral);
        Assertions.assertEquals(Type.BIGINT, desc.getType());

        // normal boolean var
        desc = new VariableExpr("enable_bucket_shuffle_join");
        VariableMgr.fillValue(var, desc);
        Assertions.assertTrue(desc.getLiteralExpr() instanceof BoolLiteral);
        Assertions.assertEquals(Type.BOOLEAN, desc.getType());
    }

    // @@auto_commit's type should be BIGINT
    @Test
    public void testAutoCommitType() throws AnalysisException {
        // Old planner
        SessionVariable sv = new SessionVariable();
        VariableExpr desc = new VariableExpr(SessionVariable.AUTO_COMMIT);
        VariableMgr.fillValue(sv, desc);
        Assertions.assertEquals(Type.BIGINT, desc.getType());
        // Nereids
        sv = new SessionVariable();
        String name = SessionVariable.AUTO_COMMIT;
        SetType setType = SetType.SESSION;
        Literal l = VariableMgr.getLiteral(sv, name, setType);
        Assertions.assertEquals(BigIntType.INSTANCE, l.getDataType());
    }

    @Test
    public void testRemovedNereidsTraceVariablesRemainCompatible() throws Exception {
        for (String name : new String[] {"enable_nereids_trace", "nereids_trace_event_mode"}) {
            SessionVariable sessionVariable = new SessionVariable();
            SetVar setVar = new SetVar(SetType.SESSION, name.toUpperCase(), new StringLiteral("ignored"));

            Assertions.assertDoesNotThrow(() -> VariableMgr.setVar(sessionVariable, setVar));
            Assertions.assertDoesNotThrow(() -> VariableMgr.setVarForNonMasterFE(sessionVariable, setVar));

            VariableExpr variableExpr = new VariableExpr(name.toUpperCase());
            VariableMgr.fillValue(sessionVariable, variableExpr);
            Assertions.assertEquals(Type.VARCHAR, variableExpr.getType());
            Assertions.assertEquals("", VariableMgr.getValue(sessionVariable, variableExpr));

            Literal literal = VariableMgr.getLiteral(sessionVariable, name.toUpperCase(), SetType.SESSION);
            Assertions.assertNotNull(literal);
            Assertions.assertEquals("", literal.getStringValue());
        }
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
                Assertions.assertNull(VariableMgr.getShownVarContext(name), name);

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
            Assertions.assertTrue(e.getMessage().contains("Unknown sql convertor feature: wrong"));
        }

        // set one var
        Assertions.assertArrayEquals(new String[] {""}, var.getSqlConvertorFeatures());
        setVar = new SetVar(SetType.SESSION, SessionVariable.ENABLE_SQL_CONVERTOR_FEATURES,
                new StringLiteral("ctas"));
        VariableMgr.setVar(var, setVar);
        Assertions.assertArrayEquals(new String[] {"ctas"}, var.getSqlConvertorFeatures());

        // set multiple var
        setVar = new SetVar(SetType.SESSION, SessionVariable.ENABLE_SQL_CONVERTOR_FEATURES,
                new StringLiteral("ctas,delete_all_comment"));
        VariableMgr.setVar(var, setVar);
        Assertions.assertArrayEquals(new String[] {"ctas", "delete_all_comment"}, var.getSqlConvertorFeatures());

        // set to empty
        setVar = new SetVar(SetType.SESSION, SessionVariable.ENABLE_SQL_CONVERTOR_FEATURES,
                new StringLiteral(""));
        VariableMgr.setVar(var, setVar);
        Assertions.assertArrayEquals(new String[] {""}, var.getSqlConvertorFeatures());
    }

    @Test
    public void testAdaptiveBatchSizeDefaultsToThrift() {
        SessionVariable var = new SessionVariable();
        TQueryOptions options = var.toThrift();

        Assertions.assertEquals(8160, var.batchSize);
        Assertions.assertEquals(8160, options.getBatchSize());
        Assertions.assertEquals(8388608L, options.getPreferredBlockSizeBytes());
    }

    @Test
    public void testAdaptiveBatchSizeSessionVariables() throws Exception {
        SessionVariable var = new SessionVariable();

        VariableMgr.setVar(var, new SetVar(SetType.SESSION, SessionVariable.BATCH_SIZE,
                new StringLiteral("12345")));
        VariableMgr.setVar(var, new SetVar(SetType.SESSION, SessionVariable.PREFERRED_BLOCK_SIZE_BYTES,
                new StringLiteral("1048576")));

        TQueryOptions options = var.toThrift();
        Assertions.assertEquals(12345, var.batchSize);
        Assertions.assertEquals(1048576L, var.preferredBlockSizeBytes);
        Assertions.assertEquals(12345, options.getBatchSize());
        Assertions.assertEquals(1048576L, options.getPreferredBlockSizeBytes());
    }

    @Test
    public void testAdaptiveBatchSizeRejectsTinyNonZeroBytes() {
        SessionVariable var = new SessionVariable();
        DdlException exception = Assertions.assertThrows(DdlException.class, () -> VariableMgr.setVar(var,
                new SetVar(SetType.SESSION, SessionVariable.PREFERRED_BLOCK_SIZE_BYTES,
                        new StringLiteral("1"))));
        Assertions.assertTrue(exception.getMessage().contains("preferred_block_size_bytes"));
    }

    @Test
    public void testAdaptiveBatchSizeRejectsZeroByteValues() {
        SessionVariable var = new SessionVariable();

        DdlException blockSizeException = Assertions.assertThrows(DdlException.class, () -> VariableMgr.setVar(var,
                new SetVar(SetType.SESSION, SessionVariable.PREFERRED_BLOCK_SIZE_BYTES,
                        new StringLiteral("0"))));
        Assertions.assertTrue(blockSizeException.getMessage().contains("preferred_block_size_bytes"));
    }

    @Test
    public void testExternalScanConsistentHashSpreadVariable() throws Exception {
        SessionVariable var = new SessionVariable();
        VariableMgr.setVar(var, new SetVar(SetType.SESSION,
                SessionVariable.USE_CONSISTENT_HASHING_FOR_EXTERNAL_SCAN, new StringLiteral("true")));
        SessionVariable hashForwarded = new SessionVariable();
        hashForwarded.setForwardedSessionVariables(var.getForwardVariables());
        Assertions.assertTrue(hashForwarded.getUseConsistentHashForExternalScan());

        Assertions.assertEquals(1, var.getExternalScanConsistentHashSpreadNum());
        for (String value : new String[] {"0", "1", "2", "3", "2147483647"}) {
            VariableMgr.setVar(var, new SetVar(SetType.SESSION,
                    SessionVariable.EXTERNAL_SCAN_CONSISTENT_HASH_SPREAD_NUM, new StringLiteral(value)));
            Assertions.assertEquals(Integer.parseInt(value), var.getExternalScanConsistentHashSpreadNum());
        }
        for (String value : new String[] {"-1", "2147483648", "abc"}) {
            Assertions.assertThrows(DdlException.class, () -> VariableMgr.setVar(var, new SetVar(SetType.SESSION,
                    SessionVariable.EXTERNAL_SCAN_CONSISTENT_HASH_SPREAD_NUM, new StringLiteral(value))));
            Assertions.assertEquals(Integer.MAX_VALUE, var.getExternalScanConsistentHashSpreadNum());
        }
        SessionVariable forwarded = new SessionVariable();
        forwarded.setForwardedSessionVariables(var.getForwardVariables());
        Assertions.assertEquals(Integer.MAX_VALUE, forwarded.getExternalScanConsistentHashSpreadNum());
        VariableMgr.setVar(var, new SetVar(SetType.SESSION,
                SessionVariable.EXTERNAL_SCAN_CONSISTENT_HASH_SPREAD_NUM, null));
        Assertions.assertEquals(1, var.getExternalScanConsistentHashSpreadNum());
    }

}
