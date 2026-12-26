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

package org.apache.doris.job.manager;

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.JobType;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.common.TaskType;
import org.apache.doris.job.executor.TaskProcessor;
import org.apache.doris.job.executor.TimerJobSchedulerTask;
import org.apache.doris.job.extensions.insert.InsertTask;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.insert.streaming.StreamingJobSchedulerTask;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.job.scheduler.JobScheduler;
import org.apache.doris.job.task.AbstractTask;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class TaskProcessorGroupManagerTest {

    private final CountDownLatch release = new CountDownLatch(1);
    private final TaskProcessorGroupManager manager = new TaskProcessorGroupManager(1, 1);
    private ThreadPoolExecutor dispatchExecutor;
    private Map<JobType, TaskProcessor> processors;
    private TaskProcessor streamingTaskProcessor;

    @BeforeEach
    public void setUp() {
        dispatchExecutor = Deencapsulation.getField(manager, "dispatchExecutor");
        processors = Deencapsulation.getField(manager, "processors");
        streamingTaskProcessor = Deencapsulation.getField(manager, "streamingTaskProcessor");
    }

    @AfterEach
    public void tearDown() {
        release.countDown();
        manager.shutdown();
    }

    @Test
    public void testInsertSaturationDoesNotBlockStreamingControl() throws Exception {
        assertPoolIsolation(false);
    }

    @Test
    public void testStreamingControlSaturationDoesNotBlockInsert() throws Exception {
        assertPoolIsolation(true);
    }

    private void assertPoolIsolation(boolean blockStreaming) throws Exception {
        saturate(blockStreaming);
        CountDownLatch completed = new CountDownLatch(1);
        Assertions.assertTrue(submit(!blockStreaming, completed::countDown),
                "The other processor must accept work while this processor is full");
        Assertions.assertTrue(completed.await(5, TimeUnit.SECONDS));
    }

    private void saturate(boolean streaming) throws Exception {
        TaskProcessor processor = streaming ? streamingTaskProcessor : processors.get(JobType.INSERT);
        ThreadPoolExecutor executor = Deencapsulation.getField(processor, "executor");
        int workers = executor.getCorePoolSize();
        CountDownLatch started = new CountDownLatch(workers);
        for (int i = 0; i < workers; i++) {
            Assertions.assertTrue(submit(streaming, () -> {
                started.countDown();
                await(release);
            }));
        }
        Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
        int queueSize = executor.getQueue().remainingCapacity();
        for (int i = 0; i < queueSize; i++) {
            Assertions.assertTrue(submit(streaming, () -> await(release)));
        }
    }

    @Test
    public void testTimerRejectionAllowsNextTick() throws Exception {
        saturate(true);
        TestStreamingJob job = new TestStreamingJob();
        TimerJobSchedulerTask<StreamingInsertJob> timer = new TimerJobSchedulerTask<>(manager, job);
        timer.run(null);
        awaitDispatch();
        Assertions.assertEquals(0L, job.created.getCount());
        Assertions.assertTrue(job.getRunningTasks().isEmpty());
        Assertions.assertTrue(job.isReadyForScheduling(null));
        Assertions.assertEquals(1L, job.completed.getCount());

        release.countDown();
        ThreadPoolExecutor executor = Deencapsulation.getField(streamingTaskProcessor, "executor");
        CountDownLatch drained = new CountDownLatch(1);
        // Wait for one worker to drain the bounded queue before submitting the next tick.
        Assertions.assertTrue(executor.getQueue().offer(drained::countDown, 5, TimeUnit.SECONDS));
        Assertions.assertTrue(drained.await(5, TimeUnit.SECONDS));
        timer.run(null);
        Assertions.assertTrue(job.completed.await(5, TimeUnit.SECONDS));
    }

    private void awaitDispatch() throws Exception {
        // A marker on the single dispatch worker runs after the preceding tick.
        CountDownLatch drained = new CountDownLatch(1);
        Assertions.assertTrue(dispatchExecutor.getQueue().offer(drained::countDown, 5, TimeUnit.SECONDS));
        Assertions.assertTrue(drained.await(5, TimeUnit.SECONDS));
    }

    private void blockDispatchWorker() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        dispatchExecutor.execute(() -> {
            started.countDown();
            await(release);
        });
        Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void testDispatchRetriesUntilCapacityReturns() throws Exception {
        Assertions.assertEquals(1, dispatchExecutor.getPoolSize());
        blockDispatchWorker();
        TestStreamingJob queued = new TestStreamingJob();
        Assertions.assertTrue(manager.dispatchTimerJob(queued));
        TestStreamingJob next = new TestStreamingJob();
        CountDownLatch submitting = new CountDownLatch(1);
        FutureTask<Boolean> submitted = new FutureTask<>(() -> {
            submitting.countDown();
            return manager.dispatchTimerJob(next);
        });
        new Thread(submitted).start();
        Assertions.assertTrue(submitting.await(5, TimeUnit.SECONDS));
        Assertions.assertThrows(TimeoutException.class, () -> submitted.get(100, TimeUnit.MILLISECONDS));
        queued.setJobStatus(JobStatus.STOPPED);
        release.countDown();
        Assertions.assertTrue(submitted.get(5, TimeUnit.SECONDS));
        Assertions.assertTrue(next.completed.await(5, TimeUnit.SECONDS));
        Assertions.assertEquals(1L, queued.created.getCount());
    }

    @Test
    public void testFullDispatchQueueTimesOut() throws Exception {
        blockDispatchWorker();
        Assertions.assertTrue(manager.dispatchTimerJob(new TestStreamingJob()));
        TestStreamingJob rejected = new TestStreamingJob();
        long start = System.nanoTime();
        Assertions.assertFalse(manager.dispatchTimerJob(rejected));
        long elapsed = System.nanoTime() - start;
        Assertions.assertTrue(elapsed >= TimeUnit.SECONDS.toNanos(1));
        Assertions.assertTrue(elapsed < TimeUnit.SECONDS.toNanos(5));
        release.countDown();
        manager.shutdown();
        Assertions.assertEquals(1L, rejected.created.getCount());
    }

    @Test
    public void testFullDispatchQueuePreservesInterrupt() throws Exception {
        blockDispatchWorker();
        Assertions.assertTrue(manager.dispatchTimerJob(new TestStreamingJob()));
        Thread.currentThread().interrupt();
        try {
            Assertions.assertFalse(manager.dispatchTimerJob(new TestStreamingJob()));
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testShutdownDrainsAcceptedJobsAndRejectsNewJobs() throws Exception {
        FutureTask<Thread> worker = new FutureTask<>(Thread::currentThread);
        dispatchExecutor.execute(worker);
        Thread thread = worker.get(5, TimeUnit.SECONDS);
        Assertions.assertTrue(thread.isDaemon());
        Assertions.assertTrue(thread.getName().startsWith("dispatch-task-"));
        TestStreamingJob job = new TestStreamingJob();
        Assertions.assertTrue(manager.dispatchTimerJob(job));
        manager.shutdown();
        Assertions.assertEquals(0L, job.completed.getCount());
        Assertions.assertTrue(dispatchExecutor.isTerminated());
        Assertions.assertFalse(manager.dispatchTimerJob(new TestStreamingJob()));
    }

    @Test
    public void testSchedulerCloseStopsDispatch() {
        ThreadPoolExecutor executor;
        try (JobScheduler<StreamingInsertJob, Map<Object, Object>> scheduler =
                new JobScheduler<>(Collections.emptyMap())) {
            scheduler.start();
            TaskProcessorGroupManager group = Deencapsulation.getField(scheduler, "taskProcessorGroupManager");
            executor = Deencapsulation.getField(group, "dispatchExecutor");
            Assertions.assertFalse(executor.isShutdown());
        }
        Assertions.assertTrue(executor.isTerminated());
    }

    @Test
    public void testInstantStreamingDispatchWhileInsertIsFull() throws Exception {
        saturate(false);
        TestStreamingJob job = new TestStreamingJob();
        JobScheduler<StreamingInsertJob, Map<Object, Object>> scheduler = new JobScheduler<>(Collections.emptyMap());
        Deencapsulation.setField(scheduler, "taskProcessorGroupManager", manager);
        scheduler.schedulerInstantJob(job, TaskType.MANUAL, null);
        Assertions.assertTrue(job.completed.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void testMtmvDispatchWhileInsertIsFull() throws Exception {
        saturate(false);
        CountDownLatch completed = new CountDownLatch(1);
        MTMVTask task = new MTMVTask() {
            @Override
            public void runTask() {
                completed.countDown();
            }
        };
        task.setStatus(TaskStatus.PENDING);
        JobExecutionConfiguration config = new JobExecutionConfiguration();
        config.setExecuteType(JobExecuteType.RECURRING);
        Assertions.assertTrue(manager.dispatchTask(task, JobType.MV, config));
        Assertions.assertTrue(completed.await(5, TimeUnit.SECONDS));
    }

    private static class TestStreamingJob extends StreamingInsertJob {
        private final CountDownLatch created = new CountDownLatch(1);
        private final CountDownLatch completed = new CountDownLatch(1);

        TestStreamingJob() {
            setJobId(1L);
            setJobName("isolation");
            setJobStatus(JobStatus.PENDING);
            JobExecutionConfiguration config = new JobExecutionConfiguration();
            config.setExecuteType(JobExecuteType.STREAMING);
            setJobConfig(config);
        }

        @Override
        public List<StreamingJobSchedulerTask> createTasks(TaskType taskType, Map<Object, Object> context) {
            created.countDown();
            StreamingJobSchedulerTask task = new StreamingJobSchedulerTask(this) {
                @Override
                public void runTask() {
                    getRunningTasks().remove(this);
                    completed.countDown();
                }
            };
            List<StreamingJobSchedulerTask> tasks = Collections.singletonList(task);
            initTasks(tasks, taskType);
            return tasks;
        }
    }

    private boolean submit(boolean streaming, Runnable action) {
        JobExecutionConfiguration config = new JobExecutionConfiguration();
        config.setExecuteType(streaming ? JobExecuteType.STREAMING : JobExecuteType.RECURRING);
        return manager.dispatchTask(task(streaming, action), JobType.INSERT, config);
    }

    private AbstractTask task(boolean streaming, Runnable action) {
        AbstractTask task;
        if (streaming) {
            task = new StreamingJobSchedulerTask(null) {
                @Override
                public void runTask() {
                    action.run();
                }
            };
        } else {
            task = new InsertTask("isolation", "db", "SELECT 1", null) {
                @Override
                public void runTask() {
                    action.run();
                }
            };
        }
        task.setStatus(TaskStatus.PENDING);
        return task;
    }

    private static void await(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Test
    public void testInit() {
        Assertions.assertEquals(1024, TaskProcessorGroupManager.normalizeQueueSize(1024));
        Assertions.assertEquals(1024, TaskProcessorGroupManager.normalizeQueueSize(-1));
        Assertions.assertEquals(16, TaskProcessorGroupManager.normalizeQueueSize(15));
        Assertions.assertEquals(1024, TaskProcessorGroupManager.normalizeQueueSize(1023));
        Assertions.assertEquals(1024, TaskProcessorGroupManager.normalizeQueueSize(-8));
        Assertions.assertEquals(2048, TaskProcessorGroupManager.normalizeQueueSize(1025));
        Assertions.assertEquals(4096, TaskProcessorGroupManager.normalizeQueueSize(2049));
    }
}
