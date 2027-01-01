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

package org.apache.doris.job.extensions.insert;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.connector.ConnectorSessionBuilder;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorTaskScheduler;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.job.base.AbstractJob;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.base.TimerDefinition;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.common.TaskType;
import org.apache.doris.job.disruptor.TimerJobEvent;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.executor.DispatchTaskHandler;
import org.apache.doris.job.executor.TaskProcessor;
import org.apache.doris.job.manager.JobManager;
import org.apache.doris.job.scheduler.JobScheduler;
import org.apache.doris.load.loadv2.LoadStatistic;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.CancelJobTaskCommand;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTVFCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.resource.workloadgroup.PausedAdmission;
import org.apache.doris.resource.workloadgroup.QueryQueue;
import org.apache.doris.resource.workloadgroup.QueueToken;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.MockedBackendFactory.DefaultPBackendServiceImpl;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class InsertTaskLifecycleTest extends TestWithFeService {
    private static final String SQL = "INSERT INTO s3(\"file_path\"=\"s3://unit-test/result_\","
            + "\"format\"=\"csv\",\"s3.endpoint\"=\"http://127.0.0.1:1\",\"s3.region\"=\"us-east-1\","
            + "\"s3.access_key\"=\"unit-test-access\",\"s3.secret_key\"=\"unit-test-secret\") "
            + "SELECT k FROM task_lifecycle_test.src";
    private String claimedJob;
    private final List<String> persisted = new ArrayList<>();
    private InsertJob job;
    private InsertTask task;
    private Execution execution;
    private Object originalJobManager;
    private EditLog originalEditLog;
    private InsertIntoTVFCommand tvfCommand;

    @FunctionalInterface
    private interface Execution {
        void run(ConnectContext ctx) throws Exception;
    }

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("task_lifecycle_test");
        createTable("CREATE TABLE task_lifecycle_test.src(k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES(\"replication_num\"=\"1\")");
    }

    @Override
    protected void runBeforeEach() throws Exception {
        connectContext.setThreadLocalInfo();
        connectContext.setDatabase("task_lifecycle_test");
        connectContext.setCurrentUserIdentity(UserIdentity.ROOT);
        JobExecutionConfiguration config = new JobExecutionConfiguration();
        config.setExecuteType(JobExecuteType.ONE_TIME);
        config.setImmediate(true);
        job = new InsertJob("task_lifecycle_job", JobStatus.RUNNING, "task_lifecycle_test", "",
                UserIdentity.ROOT, config, System.currentTimeMillis(), SQL);
        job.setS3SqlMode(SqlModeHelper.MODE_PIPES_AS_CONCAT);
        JobManager manager = new JobManager();
        manager.replayCreateJob(job);
        originalJobManager = Env.getCurrentEnv().getJobManager();
        originalEditLog = Env.getCurrentEnv().getEditLog();
        Deencapsulation.setField(Env.getCurrentEnv(), "jobManager", manager);
        EditLog editLog = Mockito.mock(EditLog.class);
        Mockito.doAnswer(invocation -> {
            AbstractJob updated = invocation.getArgument(0);
            persisted.add(GsonUtils.GSON.toJson(updated));
            return null;
        }).when(editLog).logUpdateJob(Mockito.any(AbstractJob.class));
        Env.getCurrentEnv().setEditLog(editLog);
        execution = ctx -> ctx.getState().setOk();
        tvfCommand = Mockito.spy((InsertIntoTVFCommand) new NereidsParser().parseSingle(SQL));
        Mockito.doAnswer(invocation -> {
            execution.run(invocation.getArgument(0));
            return null;
        }).when(tvfCommand).run(Mockito.any(ConnectContext.class), Mockito.any(StmtExecutor.class));
        persisted.clear();
        task = job.commonCreateTasks(TaskType.SCHEDULED, null).get(0);
        Assertions.assertEquals(1, persisted.size());
        claimedJob = persisted.get(0);
        persisted.clear();
    }

    @AfterEach
    public void restoreEnvironment() {
        Deencapsulation.setField(Env.getCurrentEnv(), "jobManager", originalJobManager);
        Env.getCurrentEnv().setEditLog(originalEditLog);
        ConnectContext.remove();
    }

    private void runTaskWithCommand() throws Exception {
        runTaskWithCommand(SQL, tvfCommand);
    }

    private void runTaskWithCommand(String sql, Command command) throws Exception {
        runTaskWithCommand(sql, command, 10);
    }

    private void runTaskWithCommand(String sql, Command command, int completionTimeoutSeconds) throws Exception {
        AtomicReference<ScanNode> registeredScan = new AtomicReference<>();
        AtomicReference<Thread> worker = new AtomicReference<>();
        AtomicReference<Thread> reusedThread = new AtomicReference<>();
        CompletableFuture<ConnectContext> reusedContext = new CompletableFuture<>();
        // Parser construction mocks must live on the actual TaskProcessor worker.
        TaskProcessor processor = new TaskProcessor(1, 2, runnable -> new Thread(() -> {
            worker.compareAndSet(null, Thread.currentThread());
            try (MockedConstruction<NereidsParser> parsers = Mockito.mockConstruction(NereidsParser.class,
                    Mockito.withSettings().defaultAnswer(Mockito.CALLS_REAL_METHODS),
                    (parser, creation) -> Mockito.doAnswer(invocation -> {
                        ConnectContext ctx = ConnectContext.get();
                        // The plan adapter retains the original statement context. Observe its real cleanup.
                        ScanNode scan = Mockito.mock(ScanNode.class);
                        ctx.getStatementContext().stopScanNodeAtClose(scan);
                        registeredScan.set(scan);
                        return sql.equals(invocation.getArgument(0)) ? command : invocation.callRealMethod();
                    }).when(parser).parseSingle(Mockito.anyString()))) {
                runnable.run();
            }
        }));
        InsertTask probe = new InsertTask("worker-reuse-probe", null, null, null) {
            @Override
            public void runTask() {
                reusedThread.set(Thread.currentThread());
                reusedContext.complete(ConnectContext.get());
            }
        };
        probe.setStatus(TaskStatus.PENDING);
        try {
            Assertions.assertTrue(processor.addTask(task));
            Assertions.assertTrue(processor.addTask(probe));
            Assertions.assertNull(reusedContext.get(completionTimeoutSeconds, TimeUnit.SECONDS));
            Assertions.assertSame(worker.get(), reusedThread.get());
            if (registeredScan.get() != null) {
                Mockito.verify(registeredScan.get()).stop();
            }
        } finally {
            processor.shutdown();
        }
    }

    private InsertTask restoredTask() {
        Assertions.assertFalse(persisted.isEmpty());
        InsertJob restored = (InsertJob) GsonUtils.GSON.fromJson(persisted.get(persisted.size() - 1), AbstractJob.class);
        return restored.queryTasks().get(0);
    }

    @Test
    public void claimedS3JobCannotAppendAgainAfterReplay() {
        InsertJob restored = (InsertJob) GsonUtils.GSON.fromJson(claimedJob, AbstractJob.class);
        Assertions.assertEquals(JobStatus.RUNNING, restored.getJobStatus());
        Assertions.assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT, restored.getS3SqlMode().longValue());
        Assertions.assertFalse(restored.isReadyForScheduling(null));
        restored.recoverInterruptedS3Job();
        Assertions.assertEquals(JobStatus.STOPPED, restored.getJobStatus());
        Assertions.assertTrue(restored.getFailMsg().getMsg().contains("Check the output"));
        Assertions.assertEquals(TaskStatus.FAILED, restoredTask().getStatus());
        restored.recoverInterruptedS3Job();
        Assertions.assertEquals(1, persisted.size());
    }

    @Test
    public void disablingTaskHistoryStillJournalsS3Claim() throws Exception {
        InsertJob noHistory = new InsertJob("no_history", JobStatus.RUNNING, "task_lifecycle_test", "",
                UserIdentity.ROOT, job.getJobConfig(), System.currentTimeMillis(), SQL);
        noHistory.setS3SqlMode(0L);
        int previousLimit = Config.max_persistence_task_count;
        try {
            Config.max_persistence_task_count = 0;
            noHistory.commonCreateTasks(TaskType.SCHEDULED, null);
        } finally {
            Config.max_persistence_task_count = previousLimit;
        }
        Assertions.assertEquals(1, persisted.size());
        InsertJob restored = (InsertJob) GsonUtils.GSON.fromJson(persisted.get(0), AbstractJob.class);
        Assertions.assertFalse(restored.isReadyForScheduling(null));
        restored.recoverInterruptedS3Job();
        Assertions.assertEquals(JobStatus.STOPPED, restored.getJobStatus());
    }

    @Test
    public void droppedJobCannotClaimAfterSchedulerPrecheck() throws Exception {
        InsertJob pending = Mockito.spy(new InsertJob("pending", JobStatus.RUNNING, "task_lifecycle_test", "",
                UserIdentity.ROOT, job.getJobConfig(), System.currentTimeMillis(), SQL));
        pending.setS3SqlMode(0L);
        JobManager manager = Env.getCurrentEnv().getJobManager();
        manager.replayCreateJob(pending);
        Mockito.doAnswer(invocation -> {
            boolean ready = (boolean) invocation.callRealMethod();
            manager.unregisterJob(pending.getJobId());
            return ready;
        }).doCallRealMethod().when(pending).isReadyForScheduling(null);
        Assertions.assertTrue(pending.commonCreateTasks(TaskType.SCHEDULED, null).isEmpty());
        Assertions.assertEquals(JobStatus.STOPPED, pending.getJobStatus());
        Assertions.assertTrue(persisted.isEmpty());
    }

    @Test
    public void createIsJournaledBeforeTimerCanSeeJob() throws Exception {
        JobManager manager = Env.getCurrentEnv().getJobManager();
        JobScheduler scheduler = Mockito.mock(JobScheduler.class);
        Deencapsulation.setField(manager, "jobScheduler", scheduler);
        InsertJob pending = newPendingS3Job(JobStatus.RUNNING);
        Mockito.doAnswer(invocation -> {
            Assertions.assertNull(manager.getJob(pending.getJobId()));
            return null;
        }).when(Env.getCurrentEnv().getEditLog()).logCreateJob(pending);

        manager.createJobInternal(pending, false);

        Mockito.verify(Env.getCurrentEnv().getEditLog()).logCreateJob(pending);
        Assertions.assertSame(pending, manager.getJob(pending.getJobId()));
    }

    @Test
    public void droppedPausedS3JobCannotResume() throws Exception {
        JobManager manager = Env.getCurrentEnv().getJobManager();
        InsertJob pending = newPendingS3Job(JobStatus.PAUSED);
        manager.replayCreateJob(pending);

        manager.unregisterJob(pending.getJobId());

        Assertions.assertNull(manager.getJob(pending.getJobId()));
        Assertions.assertEquals(JobStatus.STOPPED, pending.getJobStatus());
        Assertions.assertThrows(IllegalArgumentException.class, () -> pending.updateJobStatus(JobStatus.RUNNING));
        Assertions.assertTrue(pending.commonCreateTasks(TaskType.SCHEDULED, null).isEmpty());
    }

    @Test
    public void recoveredTimerRejectionCompletesS3Job() throws Exception {
        JobManager manager = Env.getCurrentEnv().getJobManager();
        InsertJob pending = restoreJob(newPendingS3Job(JobStatus.RUNNING));
        manager.replayCreateJob(pending);
        TaskProcessor processor = Mockito.mock(TaskProcessor.class);
        TimerJobEvent<InsertJob> event = new TimerJobEvent<>();
        event.setJob(pending);

        new DispatchTaskHandler<InsertJob>(Map.of(pending.getJobType(), processor), processor).onEvent(event);

        Mockito.verify(processor).addTask(Mockito.any(InsertTask.class));
        Assertions.assertEquals(JobStatus.FINISHED, pending.getJobStatus());
        Assertions.assertEquals(1, pending.getFailedTaskCount().get());
        Assertions.assertEquals(TaskStatus.FAILED, pending.queryTasks().get(0).getStatus());
        Assertions.assertTrue(pending.getRunningTasks().isEmpty());
    }

    private InsertJob newPendingS3Job(JobStatus status) {
        JobExecutionConfiguration config = new JobExecutionConfiguration();
        config.setExecuteType(JobExecuteType.ONE_TIME);
        config.setImmediate(true);
        TimerDefinition timer = new TimerDefinition();
        timer.setStartTimeMs(System.currentTimeMillis());
        config.setTimerDefinition(timer);
        InsertJob pending = new InsertJob("pending", status, "task_lifecycle_test", "",
                UserIdentity.ROOT, config, System.currentTimeMillis(), SQL);
        pending.setS3SqlMode(0L);
        return pending;
    }

    private InsertJob restoreJob(InsertJob source) throws IOException {
        ByteArrayOutputStream image = new ByteArrayOutputStream();
        source.write(new DataOutputStream(image));
        return (InsertJob) AbstractJob.readFields(new DataInputStream(new ByteArrayInputStream(image.toByteArray())));
    }

    @Test
    public void pausedClaimCannotResumeAfterReplay() throws Exception {
        job.updateJobStatus(JobStatus.PAUSED);
        Assertions.assertEquals(TaskStatus.CANCELED, task.getStatus());
        InsertJob restored = restoreJob(job);
        for (InsertJob paused : List.of(job, restored)) {
            JobException error = Assertions.assertThrows(JobException.class,
                    () -> paused.updateJobStatus(JobStatus.RUNNING));
            Assertions.assertTrue(error.getMessage().contains("Check the output"));
            Assertions.assertEquals(JobStatus.PAUSED, paused.getJobStatus());
        }
    }

    @Test
    public void unclaimedJobResumesWithCreatorContextAfterReplay() throws Exception {
        InsertJob pending = newPendingS3Job(JobStatus.PAUSED);
        pending.setS3Catalog("external_source");
        pending.setCurrentDbName("");
        pending.setS3TimeZone("+07:00");
        InsertJob restored = restoreJob(pending);
        restored.getJobConfig().getTimerDefinition().setLatestSchedulerTimeMs(System.currentTimeMillis());
        JobManager manager = Env.getCurrentEnv().getJobManager();
        manager.replayCreateJob(restored);
        JobScheduler scheduler = Mockito.mock(JobScheduler.class);
        Deencapsulation.setField(manager, "jobScheduler", scheduler);
        Mockito.doAnswer(invocation -> {
            Assertions.assertEquals(JobStatus.RUNNING, restored.getJobStatus());
            Assertions.assertEquals(1, persisted.size());
            restored.commonCreateTasks(TaskType.SCHEDULED, null);
            return null;
        }).when(scheduler).scheduleOneJob(restored);

        manager.alterJobStatus(restored.getJobId(), JobStatus.RUNNING);

        Mockito.verify(scheduler).scheduleOneJob(restored);
        InsertTask worker = restored.getRunningTasks().get(0);
        try {
            worker.before();
            Assertions.assertEquals("external_source", ConnectContext.get().getDefaultCatalog());
            Assertions.assertEquals("+07:00", ConnectContext.get().getSessionVariable().getTimeZone());
        } finally {
            worker.closeOrReleaseResources();
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void workerUsesCreatorSqlMode() throws Exception {
        try {
            task.before();
            Assertions.assertTrue(SqlModeHelper.hasPipeAsConcat());
        } finally {
            task.closeOrReleaseResources();
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void pendingCancellationIsPersistedAndNeverExecutes() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        execution = ctx -> runs.incrementAndGet();
        new CancelJobTaskCommand(job.getJobName(), task.getTaskId()).doRun(connectContext);
        runTaskWithCommand();
        Assertions.assertEquals(0, runs.get());
        Assertions.assertEquals(TaskStatus.CANCELED, task.getStatus());
        Assertions.assertEquals(JobStatus.FINISHED, job.getJobStatus());
        Assertions.assertNotNull(task.getFinishTimeMs());
        Assertions.assertEquals(1, job.getCanceledTaskCount().get());
        Assertions.assertEquals(0, job.getSucceedTaskCount().get());
        Assertions.assertEquals(1, persisted.size());
        InsertJob snapshot = (InsertJob) GsonUtils.GSON.fromJson(persisted.get(0), AbstractJob.class);
        Assertions.assertEquals(JobStatus.FINISHED, snapshot.getJobStatus());
        InsertTask restored = restoredTask();
        Assertions.assertEquals(TaskStatus.CANCELED, restored.getStatus());
        Assertions.assertEquals(task.getFinishTimeMs(), restored.getFinishTimeMs());
        Assertions.assertEquals("insert task canceled", restored.getErrMsg());
        Assertions.assertEquals("CANCELED", restored.getTvfInfo("task_lifecycle_job").getColumnValue().get(4).getStringVal());
    }

    @Test
    public void successIsPersistedAndCallbackIsNotRepeated() throws Exception {
        runTaskWithCommand();
        Assertions.assertEquals(TaskStatus.SUCCESS, task.getStatus());
        Assertions.assertEquals(JobStatus.FINISHED, job.getJobStatus());
        Assertions.assertEquals(1, job.getSucceedTaskCount().get());
        Assertions.assertNotNull(task.getFinishTimeMs());
        Assertions.assertEquals(TaskStatus.SUCCESS, restoredTask().getStatus());
        Assertions.assertFalse(task.onSuccess());
        Assertions.assertFalse(task.cancel(true));
        Assertions.assertEquals(1, job.getSucceedTaskCount().get());
        Assertions.assertSame(connectContext, ConnectContext.get());
    }

    @Test
    public void failureHasTimeErrorAndFinishedJobAndSurvivesSerialization() throws Exception {
        execution = ctx -> ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "S3 upload failed");
        runTaskWithCommand();
        Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
        Assertions.assertEquals(JobStatus.FINISHED, job.getJobStatus());
        Assertions.assertEquals(1, job.getFailedTaskCount().get());
        Assertions.assertNotNull(task.getFinishTimeMs());
        Assertions.assertTrue(restoredTask().getErrMsg().contains("S3 upload failed"));
        Assertions.assertEquals(TaskStatus.FAILED, restoredTask().getStatus());
        Assertions.assertFalse(task.onSuccess());
        Assertions.assertFalse(task.cancel(true));
    }

    private void cancelDuringExecution(boolean lateFailure) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        execution = ctx -> {
            entered.countDown();
            Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
            if (lateFailure) {
                throw new UserException("late failure must not replace cancellation");
            }
            ctx.getState().setOk();
        };
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try {
            Future<?> future = thread.submit(() -> {
                runTaskWithCommand();
                Assertions.assertNull(ConnectContext.get());
                return null;
            });
            Assertions.assertTrue(entered.await(10, TimeUnit.SECONDS));
            new CancelJobTaskCommand(job.getJobName(), task.getTaskId()).doRun(connectContext);
            Assertions.assertSame(connectContext, ConnectContext.get(), "cancel must retain its caller's context");
            release.countDown();
            future.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(TaskStatus.CANCELED, task.getStatus());
            Assertions.assertEquals("insert task canceled", task.getErrMsg());
            Assertions.assertEquals(0, job.getSucceedTaskCount().get());
            Assertions.assertEquals(0, job.getFailedTaskCount().get());
            Assertions.assertEquals(1, job.getCanceledTaskCount().get());
            Assertions.assertEquals(TaskStatus.CANCELED, restoredTask().getStatus());
        } finally {
            release.countDown();
            thread.shutdownNow();
        }
    }

    @Test
    public void runningCancellationKeepsHandlesAliveAndIgnoresLateSuccess() throws Exception {
        cancelDuringExecution(false);
    }

    @Test
    public void lateFailureCannotOverwriteCancellationReason() throws Exception {
        cancelDuringExecution(true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void cancelJobBeforeAdmissionTokenPublication(boolean stopJob) throws Exception {
        QueryQueue queue = Mockito.spy(new QueryQueue(1, 1, 1, 60000));
        QueueToken holder = queue.getToken(1);
        Assertions.assertTrue(holder.isReadyToRun());
        int dispatchesBefore = DefaultPBackendServiceImpl.getExecPlanFragmentCalls();
        ExecutorService threads = Executors.newFixedThreadPool(2);
        try (PausedAdmission admission = new PausedAdmission(queue)) {
            Mockito.doAnswer(call -> {
                ConnectContext ctx = call.getArgument(0);
                // Keep the empty test table's scan in the plan so Coordinator enters the query queue.
                ctx.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION,OLAP_SCAN_TABLET_PRUNE");
                PausedAdmission.useQueue(ctx, queue);
                try (MockedStatic<EnvFactory> ignored = admission.observeCancellation(ctx)) {
                    return call.callRealMethod();
                }
            }).when(tvfCommand).run(Mockito.any(ConnectContext.class), Mockito.any(StmtExecutor.class));
            Future<?> run = threads.submit(() -> {
                runTaskWithCommand(SQL, tvfCommand, 60);
                return null;
            });
            QueueToken waiting = admission.awaitWaiter();
            Assertions.assertFalse(waiting.isReadyToRun());
            Future<?> cancel = threads.submit(() -> {
                if (stopJob) {
                    job.updateJobStatus(JobStatus.STOPPED);
                } else {
                    new CancelJobTaskCommand(job.getJobName(), task.getTaskId()).doRun(connectContext);
                }
                return null;
            });
            Coordinator coordinator = admission.awaitFirstCancel();
            Assertions.assertTrue(coordinator.getCoordinatorContext().getQueueToken().isEmpty());
            Assertions.assertEquals(TStatusCode.CANCELLED, coordinator.getExecStatus().getErrorCode());
            admission.publish();
            Assertions.assertDoesNotThrow(() -> cancel.get(5, TimeUnit.SECONDS),
                    "Job cancellation remained blocked after admission token publication");
            run.get(10, TimeUnit.SECONDS);

            Assertions.assertEquals(TaskStatus.CANCELED, task.getStatus());
            Assertions.assertEquals(1, job.getCanceledTaskCount().get());
            Assertions.assertEquals(stopJob ? JobStatus.STOPPED : JobStatus.FINISHED, job.getJobStatus());
            Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(coordinator.getQueryId()));
            Assertions.assertTrue(coordinator.getDispatchedBackendIds().isEmpty());
            Assertions.assertEquals(dispatchesBefore, DefaultPBackendServiceImpl.getExecPlanFragmentCalls());
            Mockito.verify(queue).releaseAndNotify(waiting);
            Assertions.assertEquals(1, queue.usedSlotCount());
        } finally {
            threads.shutdown();
            try {
                Assertions.assertTrue(threads.awaitTermination(30, TimeUnit.SECONDS));
            } finally {
                queue.releaseAndNotify(holder);
            }
        }
    }

    @Test
    public void arbitraryCommandsAreRejected() throws Exception {
        Deencapsulation.setField(task, "sql", "SELECT 1");
        runTaskWithCommand();
        Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
        Assertions.assertTrue(task.getErrMsg().contains("Unsupported INSERT JOB command"));
    }

    @Test
    public void initializationFailureRunsFinishCallbacksWithoutAnExecutor() throws Exception {
        AtomicInteger finishes = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        AtomicReference<ConnectorTaskScheduler> group = new AtomicReference<>();
        ScanNode scan = Mockito.mock(ScanNode.class);
        Mockito.doAnswer(invocation -> {
            ConnectContext ctx = ConnectContext.get();
            Assertions.assertNull(ctx.getExecutor());
            Assertions.assertSame(ctx, ctx.getStatementContext().getConnectContext());
            ConnectorSession session = ConnectorSessionBuilder.from(ctx).withCatalogId(1).build();
            session.getStatementScope().computeIfAbsent("initialization-resource",
                    () -> (AutoCloseable) closes::incrementAndGet);
            group.set(session.getTaskScheduler(ConnectorTaskScheduler.Stage.METADATA));
            ctx.getStatementContext().stopScanNodeAtClose(scan);
            QeProcessorImpl.INSTANCE.registerQueryFinishCallback(DebugUtil.printId(ctx.queryId()),
                    finishes::incrementAndGet);
            throw new AnalysisException("injected initialization failure");
        }).when(tvfCommand).validateJobTarget();
        runTaskWithCommand();
        Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
        Assertions.assertTrue(task.getErrMsg().contains("injected initialization failure"));
        Assertions.assertEquals(1, finishes.get());
        Assertions.assertEquals(1, closes.get());
        Assertions.assertTrue(group.get().isClosed());
        Mockito.verify(scan).stop();
    }

    @Test
    public void tableInsertKeepsRunWithUpdateInfoAndLabel() throws Exception {
        String sql = "INSERT INTO example_table SELECT 1";
        Deencapsulation.setField(task, "sql", sql);
        AtomicInteger tableRuns = new AtomicInteger();
        InsertIntoTableCommand command = Mockito.spy((InsertIntoTableCommand) new NereidsParser().parseSingle(sql));
        Mockito.doAnswer(invocation -> {
            tableRuns.incrementAndGet();
            ConnectContext ctx = invocation.getArgument(0);
            ctx.getSessionVariable().setQueryTimeoutS(7);
            ctx.getSessionVariable().setInsertTimeoutS(900);
            Assertions.assertEquals(7, ctx.getExecTimeoutS());
            Assertions.assertSame(invocation.getArgument(1), ctx.getExecutor());
            ctx.getState().setOk();
            return null;
        }).when(command).runWithUpdateInfo(Mockito.any(ConnectContext.class), Mockito.any(StmtExecutor.class),
                Mockito.nullable(LoadStatistic.class));
        runTaskWithCommand(sql, command);
        Assertions.assertEquals(job.getJobId() + "_" + task.getTaskId(), command.getLabelName().get());
        Assertions.assertEquals(1, tableRuns.get());
        Assertions.assertEquals(TaskStatus.SUCCESS, task.getStatus());
    }

    @Test
    public void backgroundContextUsesFreshSessionTimeout() throws Exception {
        int defaultTimeout = new ConnectContext().getSessionVariable().getQueryTimeoutS();
        connectContext.getSessionVariable().setQueryTimeoutS(7);
        execution = ctx -> {
            Assertions.assertNotSame(connectContext, ctx);
            Assertions.assertEquals(defaultTimeout, ctx.getSessionVariable().getQueryTimeoutS());
            ctx.getState().setOk();
        };
        runTaskWithCommand();
        Assertions.assertEquals(TaskStatus.SUCCESS, task.getStatus());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void taskProcessorClosesQueryResourcesAfterSuccessAndFailure(boolean failure) throws Exception {
        AtomicReference<QueryResources> resources = new AtomicReference<>();
        execution = ctx -> {
            resources.set(new QueryResources(ctx));
            if (failure) {
                throw new UserException("planning failed before coordinator creation");
            }
            ctx.getState().setOk();
        };
        runTaskWithCommand();
        Assertions.assertEquals(failure ? TaskStatus.FAILED : TaskStatus.SUCCESS, task.getStatus());
        resources.get().assertClosed();
    }

    private static class QueryResources {
        private final ConnectContext ctx;
        private final StmtExecutor executor;
        private final SplitAssignment assignment = Mockito.mock(SplitAssignment.class);
        private final ScanNode scan = Mockito.mock(ScanNode.class);
        private final AtomicInteger unregisters = new AtomicInteger();
        private final AtomicInteger finishes = new AtomicInteger();
        private final AtomicInteger statementCloses = new AtomicInteger();
        private final ConnectorTaskScheduler group;
        private final ConnectorStatementScope scope;

        QueryResources(ConnectContext ctx) {
            this.ctx = ctx;
            executor = ctx.getExecutor();
            Assertions.assertNotNull(executor, "parsed executor must be bound before the command plans");
            executor.registerSplitAssignment(assignment, unregisters::incrementAndGet);
            executor.registerQueryCancellationCallback(() -> { });
            ctx.getStatementContext().stopScanNodeAtClose(scan);
            ConnectorSession session = ConnectorSessionBuilder.from(ctx).withCatalogId(1).build();
            scope = session.getStatementScope();
            scope.computeIfAbsent("statement-resource", () -> (AutoCloseable) statementCloses::incrementAndGet);
            scope.computeIfAbsentForPlanning("planning-value", Object::new);
            group = session.getTaskScheduler(ConnectorTaskScheduler.Stage.METADATA);
            QeProcessorImpl.INSTANCE.registerQueryFinishCallback(DebugUtil.printId(ctx.queryId()), finishes::incrementAndGet);
        }

        void assertClosed() {
            Mockito.verify(assignment).stop();
            Mockito.verify(scan).stop();
            Assertions.assertEquals(1, unregisters.get());
            Assertions.assertEquals(1, finishes.get());
            Assertions.assertEquals(1, statementCloses.get());
            Assertions.assertNull(scope.getIfPresent("planning-value"));
            Assertions.assertThrows(CancellationException.class,
                    () -> scope.computeIfAbsent("after-close", Object::new));
            Assertions.assertTrue(group.isClosed());
            List<?> callbacks = Deencapsulation.getField(executor, "queryCancelCallbacks");
            Assertions.assertTrue(callbacks.isEmpty());
            QeProcessorImpl.INSTANCE.unregisterQuery(ctx.queryId());
            Assertions.assertEquals(1, finishes.get(), "query finish callbacks run once");
        }
    }
}
