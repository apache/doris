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

package org.apache.doris.job.extensions.insert.streaming;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.common.Pair;
import org.apache.doris.common.Status;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.jdbc.client.JdbcClient;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.manager.StreamingTaskManager;
import org.apache.doris.job.offset.jdbc.JdbcTvfSourceOffsetProvider;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.load.EtlJobType;
import org.apache.doris.load.loadv2.InsertLoadJob;
import org.apache.doris.load.loadv2.JobState;
import org.apache.doris.load.loadv2.LoadJob;
import org.apache.doris.load.loadv2.LoadManager;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.stats.StatsErrorEstimator;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.planner.Planner;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public class StreamingInsertTaskLoadJobRegistrationTest extends TestWithFeService {
    private static final String DB_NAME = "streaming_load_job_reg_db";
    private static final String TARGET_TABLE = "t_cdc_target";
    private static final String SOURCE_TABLE = "t_plain_source";
    private static final String CDC_SQL = "INSERT INTO " + DB_NAME + "." + TARGET_TABLE + " (k1, k2) "
            + "SELECT k1, k2 FROM cdc_stream("
            + "\"type\" = \"mysql\", "
            + "\"jdbc_url\" = \"jdbc:mysql://127.0.0.1:3306/src_db\", "
            + "\"database\" = \"src_db\", "
            + "\"table\" = \"src_tbl\", "
            + "\"offset\" = \"latest\")";

    private long dbId;
    private long targetTableId;

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase(DB_NAME);
        useDatabase(DB_NAME);
        createTable("CREATE TABLE " + DB_NAME + "." + TARGET_TABLE + " ("
                + "k1 INT NOT NULL, "
                + "k2 VARCHAR(32) NULL"
                + ") DUPLICATE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1')");
        createTable("CREATE TABLE " + DB_NAME + "." + SOURCE_TABLE + " ("
                + "k1 INT NOT NULL, "
                + "k2 VARCHAR(32) NULL"
                + ") DUPLICATE KEY(k1) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1')");

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException(DB_NAME);
        OlapTable table = (OlapTable) db.getTableOrDdlException(TARGET_TABLE);
        dbId = db.getId();
        targetTableId = table.getId();
    }

    @Test
    public void testCdcRepeatedBatchesRegisterOnlyExecutionLoadJob() throws Exception {
        LoadManager loadManager = Env.getCurrentEnv().getLoadManager();
        clearDbLoadJobs(loadManager, dbId);

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException(DB_NAME);
        OlapTable targetTable = (OlapTable) db.getTableOrDdlException(TARGET_TABLE);
        List<Column> originalSchema = targetTable.getFullSchema();
        List<Column> changedSchema = originalSchema.stream().map(Column::new).collect(Collectors.toList());
        changedSchema.get(1).setDefaultValueInfo(new Column("k2", originalSchema.get(1).getType(),
                false, null, "9", ""));

        long jobId = Env.getCurrentEnv().getNextId();
        Map<String, String> tvfProps = cdcTvfProperties();
        JdbcTvfSourceOffsetProvider provider = new JdbcTvfSourceOffsetProvider();
        provider.ensureInitialized(jobId, tvfProps);
        StreamingJobProperties jobProperties = new StreamingJobProperties(Collections.emptyMap());
        StreamingTaskManager taskManager = Env.getCurrentEnv().getJobManager().getStreamingTaskManager();

        GlobalTransactionMgrIface realTxnMgr = Env.getCurrentGlobalTransactionMgr();
        GlobalTransactionMgrIface delegatingTxnMgr = Mockito.mock(
                GlobalTransactionMgrIface.class, AdditionalAnswers.delegatesTo(realTxnMgr));
        Mockito.doReturn(true).when(delegatingTxnMgr).commitAndPublishTransactionWithRetry(
                Mockito.any(), Mockito.anyList(), Mockito.anyLong(), Mockito.anyList(),
                Mockito.anyLong(), Mockito.any(), Mockito.anyList());

        ConnectContext savedCtx = ConnectContext.get();
        Set<String> expectedLabels = new HashSet<>();
        Set<Long> expectedTaskIds = new HashSet<>();
        AtomicBoolean inRunPhase = new AtomicBoolean(false);
        AtomicBoolean forceSchemaRetry = new AtomicBoolean(false);
        AtomicInteger runPlanAttempts = new AtomicInteger(0);
        AtomicLong activeTaskId = new AtomicLong(-1L);

        EnvFactory realEnvFactory = EnvFactory.getInstance();
        EnvFactory delegatingEnvFactory = Mockito.mock(
                EnvFactory.class, AdditionalAnswers.delegatesTo(realEnvFactory));
        Mockito.doAnswer(invocation -> {
            Coordinator realCoordinator = realEnvFactory.createCoordinator(
                    (ConnectContext) invocation.getArgument(0),
                    (Planner) invocation.getArgument(1),
                    (StatsErrorEstimator) invocation.getArgument(2),
                    (Long) invocation.getArgument(3));
            if (inRunPhase.get()) {
                int attempt = runPlanAttempts.incrementAndGet();
                if (forceSchemaRetry.get() && attempt == 1) {
                    // Mutate target schema after planning snapshots it so initPlan retries before registering.
                    targetTable.writeLock();
                    try {
                        targetTable.setNewFullSchema(changedSchema);
                    } finally {
                        targetTable.writeUnlock();
                    }
                } else if (forceSchemaRetry.get() && attempt == 2) {
                    Assertions.assertNull(loadManager.getLoadJob(activeTaskId.get()));
                    assertDbLoadIndexState(loadManager, expectedTaskIds, expectedLabels);
                }
            }
            return spyNonEmptyCoordinator(realCoordinator);
        }).when(delegatingEnvFactory)
                .createCoordinator(Mockito.any(), Mockito.any(Planner.class), Mockito.any(), Mockito.anyLong());

        try (MockedStatic<StreamingJobUtils> jobUtilsMock =
                        Mockito.mockStatic(StreamingJobUtils.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            jobUtilsMock.when(() -> StreamingJobUtils.getJdbcClient(Mockito.any(), Mockito.anyMap()))
                    .thenAnswer(invocation -> createMockJdbcClient());
            envFactoryMock.when(EnvFactory::getInstance).thenReturn(delegatingEnvFactory);
            envMock.when(Env::getCurrentGlobalTransactionMgr).thenReturn(delegatingTxnMgr);

            for (int batch = 1; batch <= 2; batch++) {
                long taskId = Env.getCurrentEnv().getNextId();
                activeTaskId.set(taskId);
                runPlanAttempts.set(0);
                forceSchemaRetry.set(batch == 2);
                StreamingInsertTask task = new StreamingInsertTask(
                        jobId, taskId, CDC_SQL, provider, DB_NAME, jobProperties, tvfProps, UserIdentity.ROOT, null);
                taskManager.addRunningTask(task);
                try {
                    inRunPhase.set(false);
                    task.before();

                    Assertions.assertEquals(taskId, task.getTaskCommand().getJobId());
                    Assertions.assertNull(loadManager.getLoadJob(taskId));
                    assertDbLoadIndexState(loadManager, expectedTaskIds, expectedLabels);

                    inRunPhase.set(true);
                    try {
                        task.run();
                    } finally {
                        inRunPhase.set(false);
                    }

                    Assertions.assertEquals(batch == 2 ? 2 : 1, runPlanAttempts.get());
                    expectedTaskIds.add(taskId);
                    expectedLabels.add(jobId + "_" + taskId);
                    assertDbLoadIndexState(loadManager, expectedTaskIds, expectedLabels);

                    LoadJob recorded = loadManager.getLoadJob(taskId);
                    Assertions.assertInstanceOf(InsertLoadJob.class, recorded);
                    Assertions.assertEquals(JobState.FINISHED, recorded.getState());
                    Assertions.assertEquals(jobId + "_" + taskId, recorded.getLabel());
                    Assertions.assertEquals(targetTableId, (Long) Deencapsulation.getField(recorded, "tableId"));
                    Assertions.assertEquals(Collections.singleton(TARGET_TABLE), recorded.getTableNames());

                    TransactionState txnState = realTxnMgr.getTransactionState(dbId, recorded.getTransactionId());
                    Assertions.assertNotNull(txnState);
                    Assertions.assertEquals(LoadJobSourceType.STREAMING_JOB, txnState.getSourceType());
                    Assertions.assertEquals(jobId, txnState.getCallbackId());
                } finally {
                    taskManager.removeRunningTask(task);
                    task.closeOrReleaseResources();
                }
            }
        } finally {
            targetTable.writeLock();
            try {
                targetTable.setNewFullSchema(originalSchema);
            } finally {
                targetTable.writeUnlock();
            }
            restoreContext(savedCtx);
            clearDbLoadJobs(loadManager, dbId);
        }
    }

    @Test
    public void testCdcCancelBetweenBeforeAndRunLeavesNoLoadJob() throws Exception {
        LoadManager loadManager = Env.getCurrentEnv().getLoadManager();
        clearDbLoadJobs(loadManager, dbId);

        long jobId = Env.getCurrentEnv().getNextId();
        long taskId = Env.getCurrentEnv().getNextId();
        Map<String, String> tvfProps = cdcTvfProperties();
        JdbcTvfSourceOffsetProvider provider = new JdbcTvfSourceOffsetProvider();
        provider.ensureInitialized(jobId, tvfProps);
        StreamingJobProperties jobProperties = new StreamingJobProperties(Collections.emptyMap());

        ConnectContext savedCtx = ConnectContext.get();
        try (MockedStatic<StreamingJobUtils> jobUtilsMock =
                Mockito.mockStatic(StreamingJobUtils.class, Mockito.CALLS_REAL_METHODS)) {
            jobUtilsMock.when(() -> StreamingJobUtils.getJdbcClient(Mockito.any(), Mockito.anyMap()))
                    .thenAnswer(invocation -> createMockJdbcClient());

            StreamingInsertTask task = new StreamingInsertTask(
                    jobId, taskId, CDC_SQL, provider, DB_NAME, jobProperties, tvfProps, UserIdentity.ROOT, null);
            try {
                task.before();
                Assertions.assertEquals(taskId, task.getTaskCommand().getJobId());
                Assertions.assertNull(loadManager.getLoadJob(taskId));
                assertDbLoadIndexState(loadManager, Collections.emptySet(), Collections.emptySet());

                task.cancel(false);
                task.run();

                Assertions.assertNull(loadManager.getLoadJob(taskId));
                assertDbLoadIndexState(loadManager, Collections.emptySet(), Collections.emptySet());
            } finally {
                task.closeOrReleaseResources();
            }
        } finally {
            restoreContext(savedCtx);
            clearDbLoadJobs(loadManager, dbId);
        }
    }

    @Test
    public void testPreliminaryInitPlanWithoutTransactionRegistersNothing() throws Exception {
        LoadManager loadManager = Env.getCurrentEnv().getLoadManager();
        clearDbLoadJobs(loadManager, dbId);

        String sql = "INSERT INTO " + DB_NAME + "." + TARGET_TABLE
                + " SELECT k1, k2 FROM " + DB_NAME + "." + SOURCE_TABLE;
        ConnectContext savedCtx = ConnectContext.get();
        try {
            ConnectContext ctx = createCtx(UserIdentity.ROOT, "127.0.0.1");
            ctx.setDatabase(DB_NAME);
            UUID uuid = UUID.randomUUID();
            ctx.setQueryId(new TUniqueId(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits()));
            StatementContext statementContext = new StatementContext(ctx, new OriginStatement(sql, 0));
            ctx.setStatementContext(statementContext);

            InsertIntoTableCommand command = (InsertIntoTableCommand) new NereidsParser().parseSingle(sql);
            long originalJobId = command.getJobId();
            Assertions.assertTrue(originalJobId > 0);

            StmtExecutor stmtExecutor = new StmtExecutor(ctx, new LogicalPlanAdapter(command, statementContext));
            command.initPlan(ctx, stmtExecutor, false);

            Assertions.assertEquals(originalJobId, command.getJobId());
            Assertions.assertTrue(command.getParsedPlan().isPresent());
            Assertions.assertNull(loadManager.getLoadJob(originalJobId));
            assertDbLoadIndexState(loadManager, Collections.emptySet(), Collections.emptySet());
        } finally {
            restoreContext(savedCtx);
            clearDbLoadJobs(loadManager, dbId);
        }
    }

    private void assertDbLoadIndexState(LoadManager loadManager, Set<Long> expectedTaskIds,
            Set<String> expectedLabels) {
        Assertions.assertEquals(0, loadManager.getLoadJobNum(JobState.PENDING, dbId));
        Assertions.assertEquals(expectedTaskIds.size(), loadManager.getLoadJobNum(JobState.FINISHED, dbId));
        Assertions.assertEquals(0L, loadManager.getLoadJobNum()
                .getOrDefault(Pair.of(EtlJobType.INSERT, JobState.PENDING), 0L));

        Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadManager, "idToLoadJob");
        Set<Long> dbJobIds = new HashSet<>();
        for (LoadJob job : idToLoadJob.values()) {
            if (job.getDbId() == dbId) {
                Assertions.assertEquals(JobState.FINISHED, job.getState());
                dbJobIds.add(job.getId());
            }
        }
        Assertions.assertEquals(expectedTaskIds, dbJobIds);

        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs =
                Deencapsulation.getField(loadManager, "dbIdToLabelToLoadJobs");
        Map<String, List<LoadJob>> labelMap = dbIdToLabelToLoadJobs.getOrDefault(dbId, Collections.emptyMap());
        Assertions.assertEquals(expectedLabels, labelMap.keySet());
        int totalLabelEntries = 0;
        for (List<LoadJob> jobs : labelMap.values()) {
            Assertions.assertEquals(1, jobs.size());
            Assertions.assertEquals(JobState.FINISHED, jobs.get(0).getState());
            totalLabelEntries += jobs.size();
        }
        Assertions.assertEquals(expectedLabels.size(), totalLabelEntries);
    }

    private void clearDbLoadJobs(LoadManager loadManager, long targetDbId) {
        Map<Long, LoadJob> idToLoadJob = Deencapsulation.getField(loadManager, "idToLoadJob");
        idToLoadJob.values().removeIf(job -> job.getDbId() == targetDbId);
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs =
                Deencapsulation.getField(loadManager, "dbIdToLabelToLoadJobs");
        dbIdToLabelToLoadJobs.remove(targetDbId);
    }

    private static Map<String, String> cdcTvfProperties() {
        Map<String, String> props = new LinkedHashMap<>();
        props.put(DataSourceConfigKeys.TYPE, "mysql");
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://127.0.0.1:3306/src_db");
        props.put(DataSourceConfigKeys.DATABASE, "src_db");
        props.put(DataSourceConfigKeys.TABLE, "src_tbl");
        props.put(DataSourceConfigKeys.OFFSET, "latest");
        return props;
    }

    private static JdbcClient createMockJdbcClient() {
        JdbcClient client = Mockito.mock(JdbcClient.class);
        Mockito.when(client.isTableExist("src_db", "src_tbl")).thenReturn(true);
        Mockito.when(client.getColumnsFromJdbc("src_db", "src_tbl")).thenReturn(Lists.newArrayList(
                new Column("k1", PrimitiveType.INT, false),
                new Column("k2", ScalarType.createVarcharType(32), true)));
        return client;
    }

    private static Coordinator spyNonEmptyCoordinator(Coordinator realCoordinator) throws Exception {
        Coordinator coordinator = Mockito.spy(realCoordinator);
        Mockito.doNothing().when(coordinator).exec();
        Mockito.doReturn(true).when(coordinator).join(Mockito.anyInt());
        Mockito.doReturn(true).when(coordinator).isDone();
        Mockito.doReturn(new Status(TStatusCode.OK, "")).when(coordinator).getExecStatus();
        Mockito.doReturn(Lists.newArrayList()).when(coordinator).getCommitInfos();
        Mockito.doReturn(ImmutableMap.of("dpp.norm.ALL", "5")).when(coordinator).getLoadCounters();
        return coordinator;
    }

    private static void restoreContext(ConnectContext savedCtx) {
        ConnectContext.remove();
        if (savedCtx != null) {
            savedCtx.setThreadLocalInfo();
        }
    }
}
