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
import org.apache.doris.catalog.Env;
import org.apache.doris.common.InternalErrorCode;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.cdc.request.TaskFailureRequest;
import org.apache.doris.job.common.FailureReason;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.insert.InsertJob;
import org.apache.doris.job.manager.JobManager;
import org.apache.doris.job.manager.StreamingTaskManager;
import org.apache.doris.job.offset.SourceOffsetProvider;
import org.apache.doris.job.offset.s3.S3EventSourceOffsetProvider;
import org.apache.doris.job.offset.s3.S3SourceOffsetProvider;
import org.apache.doris.job.scheduler.StreamingTaskScheduler;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TxnStateCallbackFactory;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class StreamingInsertJobStatusTransitionTest {

    private static StreamingInsertJob newJob(JobStatus status) {
        StreamingInsertJob job = Deencapsulation.newInstance(StreamingInsertJob.class);
        Deencapsulation.setField(job, "lock", new ReentrantReadWriteLock(true));
        Deencapsulation.setField(job, "jobId", 8001L);
        Deencapsulation.setField(job, "jobName", "test_job");
        Deencapsulation.setField(job, "jobStatus", status);
        return job;
    }

    @Test
    public void testErrorMsgKeepsReadableCharactersAndValidJson() {
        String message = TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED
                + " Table: source.orders -> target.orders; columns added=[city]."
                + " Source DDL: [ALTER TABLE orders ADD city VARCHAR(30) COMMENT 'city']"
                + "\nDetails: \"quoted\", path=C:\\data";
        String json = visibleErrorMsg(new FailureReason(message));

        Assertions.assertTrue(json.contains("source.orders -> target.orders"), json);
        Assertions.assertTrue(json.contains("columns added=[city]"), json);
        Assertions.assertTrue(json.contains("COMMENT 'city'"), json);
        Assertions.assertFalse(json.contains("\\" + "u003e"), json);
        Assertions.assertFalse(json.contains("\\" + "u003d"), json);
        Assertions.assertFalse(json.contains("\\" + "u0027"), json);
        JsonObject parsed = JsonParser.parseString(json).getAsJsonObject();
        Assertions.assertEquals("CANNOT_RESUME_ERR", parsed.get("code").getAsString());
        Assertions.assertEquals(message, parsed.get("msg").getAsString());
    }

    @Test
    public void testErrorMsgIsEmptyWithoutFailure() {
        Assertions.assertEquals("", visibleErrorMsg(null));
    }

    private static String visibleErrorMsg(FailureReason reason) {
        StreamingInsertJob job = newJob(JobStatus.PAUSED);
        job.setCreateUser(UserIdentity.ROOT);
        JobExecutionConfiguration config = new JobExecutionConfiguration();
        config.setExecuteType(JobExecuteType.STREAMING);
        job.setJobConfig(config);
        job.setExecuteSql("SELECT 1");
        job.setEncryptedSql("SELECT 1");
        job.setFailureReason(reason);
        int index = InsertJob.SCHEMA.stream().map(column -> column.getName()).toList().indexOf("ErrorMsg");
        return job.getTvfInfo().getColumnValue().get(index).getStringVal();
    }

    @Test
    public void testPendingIsPromotedToRunning() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.PENDING));
        ReentrantReadWriteLock lock = Deencapsulation.getField(job, "lock");
        Mockito.doAnswer(invocation -> {
            Assertions.assertTrue(lock.isWriteLockedByCurrentThread());
            return Mockito.mock(StreamingInsertTask.class);
        }).when(job).createStreamingTask();

        Assertions.assertTrue(job.tryStartJob());
        Mockito.verify(job).createStreamingTask();
        Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
    }

    @Test
    public void testSchedulingFailureCountsTaskOnce() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.PENDING));
        StreamingInsertTask task = new StreamingInsertTask(job.getJobId(), 101L, "", new S3SourceOffsetProvider(),
                "test_db", null, Collections.emptyMap(), UserIdentity.ROOT, null);
        Mockito.doReturn(true).when(job).isTvfJob();
        Mockito.doReturn(task).when(job).createStreamingInsertTask();
        Env env = Mockito.mock(Env.class);
        JobManager<?, ?> jobManager = Mockito.mock(JobManager.class);
        StreamingTaskManager taskManager = new StreamingTaskManager();
        Mockito.when(env.getJobManager()).thenReturn(jobManager);
        Mockito.when(jobManager.getStreamingTaskManager()).thenReturn(taskManager);
        Mockito.doReturn(job).when(jobManager).getJob(task.getJobId());

        try (MockedStatic<Env> envMock = Mockito.mockStatic(Env.class);
                MockedStatic<DebugPointUtil> debug = Mockito.mockStatic(DebugPointUtil.class)) {
            envMock.when(Env::getCurrentEnv).thenReturn(env);
            String debugPoint = "StreamingJob.scheduleTask.exception";
            debug.when(() -> DebugPointUtil.isEnable(debugPoint)).thenReturn(true);
            Assertions.assertTrue(job.tryStartJob());
            Assertions.assertSame(task, taskManager.getNeedScheduleTasksQueue().peek());

            // Run the scheduler's worker on this thread so it sees the scoped debug point.
            StreamingTaskScheduler scheduler = new StreamingTaskScheduler();
            ThreadPoolExecutor pool = Mockito.mock(ThreadPoolExecutor.class);
            Deencapsulation.setField(scheduler, "threadPool", pool);
            Deencapsulation.invoke(scheduler, "process");
            ArgumentCaptor<Runnable> worker = ArgumentCaptor.forClass(Runnable.class);
            Mockito.verify(pool).execute(worker.capture());
            worker.getValue().run();

            Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
            Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
            Assertions.assertEquals(1, job.getFailedTaskCount().get());
            Assertions.assertEquals("debug point " + debugPoint, task.getErrMsg());

            job.onStreamTaskFail(task, "late failure");
            Assertions.assertEquals(1, job.getFailedTaskCount().get());
            Assertions.assertEquals(0, job.getCanceledTaskCount().get());
            Assertions.assertEquals("debug point " + debugPoint, task.getErrMsg());
            Assertions.assertEquals(List.of(task), job.queryAllStreamTasks());
        }
    }

    @Test
    public void testPausedSurvivesTheRunningWrite() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.PAUSED));

        Assertions.assertFalse(job.tryStartJob());
        Mockito.verify(job, Mockito.never()).createStreamingTask();
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
    }

    private static void dropJob(StreamingInsertJob job) throws JobException {
        JobManager<StreamingInsertJob, Map<Object, Object>> manager = new JobManager<>();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            GlobalTransactionMgrIface transactionMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            TxnStateCallbackFactory callbacks = new TxnStateCallbackFactory();
            env.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactionMgr);
            Mockito.when(transactionMgr.getCallbackFactory()).thenReturn(callbacks);
            job.onRegister();
            Assertions.assertSame(job, callbacks.getCallback(job.getJobId()));
            manager.dropJobInternal(job, false);
            Assertions.assertNull(callbacks.getCallback(job.getJobId()));
        }
    }

    @Test
    public void testDropPreventsLateStart() throws Exception {
        for (JobStatus status : List.of(JobStatus.PENDING, JobStatus.PAUSED)) {
            StreamingInsertJob job = Mockito.spy(newJob(status));
            Mockito.doNothing().when(job).logDeleteOperation();
            dropJob(job);

            Assertions.assertEquals(JobStatus.STOPPED, job.getJobStatus());
            Assertions.assertFalse(job.tryStartJob());
            Mockito.verify(job, Mockito.never()).createStreamingTask();
        }
    }

    @Test
    public void testDropPreservesFinishedStatus() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.FINISHED));
        Mockito.doNothing().when(job).logDeleteOperation();
        JobManager<StreamingInsertJob, Map<Object, Object>> manager = new JobManager<>();
        manager.dropJobInternal(job, false);
        Assertions.assertEquals(JobStatus.FINISHED, job.getJobStatus());
    }

    @Test
    public void testDropCancelsFirstTaskWhileJobStillPending() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.PENDING));
        Mockito.doNothing().when(job).logDeleteOperation();
        AbstractStreamingTask task = new StreamingMultiTblTask(
                job.getJobId(), 101L, null, null, null, "db", null, null, null, null);
        CountDownLatch taskCreated = new CountDownLatch(1);
        CountDownLatch dropReadStatus = new CountDownLatch(1);
        Thread dropThread = Thread.currentThread();
        Mockito.doAnswer(invocation -> {
            JobStatus status = (JobStatus) invocation.callRealMethod();
            if (Thread.currentThread() == dropThread) {
                dropReadStatus.countDown();
            }
            return status;
        }).when(job).getJobStatus();
        Mockito.doAnswer(invocation -> {
            job.runningStreamTask = task;
            taskCreated.countDown();
            // Hold the job lock until DROP has observed PENDING.
            Assertions.assertTrue(dropReadStatus.await(10, TimeUnit.SECONDS));
            return task;
        }).when(job).createStreamingTask();

        FutureTask<Boolean> start = new FutureTask<>(job::tryStartJob);
        new Thread(start, "streaming-job-start").start();
        Assertions.assertTrue(taskCreated.await(10, TimeUnit.SECONDS));
        dropJob(job);
        Assertions.assertTrue(start.get(10, TimeUnit.SECONDS));
        Assertions.assertEquals(JobStatus.STOPPED, job.getJobStatus());
        Assertions.assertEquals(TaskStatus.CANCELED, task.getStatus());
        Assertions.assertEquals(1, job.getCanceledTaskCount().get());
        Assertions.assertEquals(0, job.getFailedTaskCount().get());
    }

    @Test
    public void testAutoResumeRechecksPausedStatusBeforeUsingRetryBudget() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.RUNNING));
        job.setFailureReason(new FailureReason("connection reset"));
        // The scheduler saw PAUSED before another thread resumed the job.
        Mockito.doReturn(JobStatus.PAUSED).doCallRealMethod().when(job).getJobStatus();
        new StreamingJobSchedulerTask(job).run();
        Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
        Assertions.assertEquals(0, job.getAutoResumeCount());
        Assertions.assertEquals(0, job.getLatestAutoResumeTimestamp());
    }

    @Test
    public void testManualResumeKeepsFailureDuringJournalWrite() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.PAUSED));
        JobExecutionConfiguration config = new JobExecutionConfiguration();
        config.setExecuteType(JobExecuteType.STREAMING);
        job.setJobConfig(config);
        job.setFailureReason(new FailureReason(InternalErrorCode.MANUAL_PAUSE_ERR, "paused"));
        job.setAutoResumeCount(1);
        job.setLatestAutoResumeTimestamp(System.currentTimeMillis());
        Mockito.doReturn(1L).when(job).getMaxAutoResumeCount();
        JobManager<StreamingInsertJob, Map<Object, Object>> manager = new JobManager<>();
        Map<Long, StreamingInsertJob> jobs = Deencapsulation.getField(manager, "jobMap");
        jobs.put(job.getJobId(), job);

        // The first scheduler tick can fail while RESUME waits for the journal.
        FailureReason failure = new FailureReason(InternalErrorCode.INTERNAL_ERR, "offset replay failed");
        ReentrantReadWriteLock lock = Deencapsulation.getField(job, "lock");
        Mockito.doAnswer(invocation -> {
            Assertions.assertFalse(lock.isWriteLockedByCurrentThread());
            Assertions.assertEquals(JobStatus.PENDING, job.getJobStatus());
            Assertions.assertTrue(job.tryPauseJob(failure));
            return null;
        }).when(job).logUpdateOperation();

        manager.alterJobStatus(job.getJobName(), JobStatus.PENDING, null);
        Mockito.verify(job).logUpdateOperation();
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
        Assertions.assertSame(failure, job.getFailureReason());
        Assertions.assertEquals(0, job.getAutoResumeCount());
        Assertions.assertEquals(0, job.getLatestAutoResumeTimestamp());
        new StreamingJobSchedulerTask(job).run();
        Assertions.assertEquals(JobStatus.PENDING, job.getJobStatus());
        Assertions.assertEquals(1, job.getAutoResumeCount());
    }

    @Test
    public void testManualResumeToleratesSchemaChangesUntilSuccess() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.PAUSED));
        Mockito.doNothing().when(job).logUpdateOperation();
        job.setFailureReason(new FailureReason(TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED + " INT -> BIGINT"));

        Assertions.assertFalse(job.isTolerateSchemaChange());
        job.alterJobStatusManually(JobStatus.PENDING, null);
        Assertions.assertTrue(job.isTolerateSchemaChange());
        Assertions.assertNull(job.getFailureReason());
        Assertions.assertEquals(JobStatus.PENDING, job.getJobStatus());

        // A failed recovery attempt keeps the acceptance until a task succeeds.
        job.updateJobStatus(JobStatus.PAUSED);
        job.setFailureReason(new FailureReason("Connection reset"));
        job.alterJobStatusManually(JobStatus.PENDING, null);
        Assertions.assertTrue(job.isTolerateSchemaChange());
    }

    @Test
    public void testOtherFailuresAndAutomaticResumeDoNotAcceptSchemaChanges() throws Exception {
        StreamingInsertJob job = Mockito.spy(newJob(JobStatus.PAUSED));
        Mockito.doNothing().when(job).logUpdateOperation();
        job.setFailureReason(new FailureReason("Replication slot invalidated"));
        job.alterJobStatusManually(JobStatus.PENDING, null);
        Assertions.assertFalse(job.isTolerateSchemaChange());

        job.updateJobStatus(JobStatus.PAUSED);
        job.setFailureReason(new FailureReason("Failed to execute schema change: injected DDL failure"));
        job.alterJobStatusManually(JobStatus.PENDING, null);
        Assertions.assertFalse(job.isTolerateSchemaChange());

        job.updateJobStatus(JobStatus.PAUSED);
        job.setFailureReason(new FailureReason(TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED + " RENAME"));
        new StreamingJobSchedulerTask(job).run();
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
        Assertions.assertFalse(job.isTolerateSchemaChange());
    }

    @Test
    public void testTvfResumeDoesNotAcceptSchemaChanges() throws Exception {
        StreamingInsertJob job = newJob(JobStatus.PAUSED);
        Deencapsulation.setField(job, "tvfType", "cdc_stream");
        job.setFailureReason(new FailureReason(TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED + " RENAME"));

        job.updateJobStatus(JobStatus.PENDING);

        Assertions.assertEquals(JobStatus.PENDING, job.getJobStatus());
        Assertions.assertFalse(job.isTolerateSchemaChange());
    }

    @Test
    public void testFailedCommitCallbackReleasesWriteLock() throws Exception {
        StreamingInsertJob job = newJob(JobStatus.RUNNING);
        ReentrantReadWriteLock lock = Deencapsulation.getField(job, "lock");
        lock.writeLock().lock();

        job.afterCommitted(null, false);

        Assertions.assertEquals(0, lock.getWriteHoldCount());
    }

    @Test
    public void testFinishedStatusCannotBeOverwritten() {
        StreamingInsertJob job = newJob(JobStatus.FINISHED);

        Assertions.assertThrows(JobException.class, () -> job.updateJobStatus(JobStatus.PAUSED));
        Assertions.assertEquals(JobStatus.FINISHED, job.getJobStatus());
    }

    @Test
    public void testPauseAndResumeKeepOffsetProviderOpen() throws Exception {
        StreamingInsertJob job = newJob(JobStatus.RUNNING);
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Deencapsulation.setField(job, "offsetProvider", provider);

        job.updateJobStatus(JobStatus.PAUSED);
        job.updateJobStatus(JobStatus.PENDING);

        Mockito.verify(provider, Mockito.never()).close();
    }

    @Test
    public void testFinalStatusesCloseOffsetProvider() throws Exception {
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            GlobalTransactionMgrIface transactionMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            TxnStateCallbackFactory callbackFactory = Mockito.mock(TxnStateCallbackFactory.class);
            env.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactionMgr);
            Mockito.when(transactionMgr.getCallbackFactory()).thenReturn(callbackFactory);
            for (JobStatus status : new JobStatus[] {JobStatus.STOPPED, JobStatus.FINISHED}) {
                StreamingInsertJob job = newJob(JobStatus.RUNNING);
                SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
                Deencapsulation.setField(job, "offsetProvider", provider);

                job.updateJobStatus(status);

                Mockito.verify(provider).close();
            }
        }
    }

    @Test
    public void testDropPendingJobPreventsLateMetadataFetch() throws Exception {
        StreamingInsertJob job = newJob(JobStatus.PENDING);
        S3EventSourceOffsetProvider provider = new S3EventSourceOffsetProvider("unused-queue");
        Deencapsulation.setField(job, "offsetProvider", provider);

        job.cleanup();
        job.updateJobStatus(JobStatus.RUNNING);

        // An old scheduler may still hold the removed job; it must not create clients with these invalid properties.
        Assertions.assertDoesNotThrow(() -> provider.fetchRemoteMeta(
                new StreamingJobProperties(Collections.emptyMap()), Collections.emptyMap()));
    }
}
