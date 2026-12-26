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

import org.apache.doris.common.Config;
import org.apache.doris.common.CustomThreadFactory;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.job.base.AbstractJob;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.common.JobType;
import org.apache.doris.job.common.TaskType;
import org.apache.doris.job.executor.TaskProcessor;
import org.apache.doris.job.task.AbstractTask;

import lombok.extern.log4j.Log4j2;
import org.apache.commons.collections4.CollectionUtils;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Log4j2
public class TaskProcessorGroupManager {
    private static final long DISPATCH_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long DISPATCH_RETRY_MS = 10;

    private static final int DEFAULT_QUEUE_SIZE = 1024;

    public static final int DEFAULT_CONSUMER_THREAD_NUM = 5;

    private static final int DISPATCH_TIMER_JOB_QUEUE_SIZE = Config.job_dispatch_timer_job_queue_size > 0
            ? Config.job_dispatch_timer_job_queue_size : DEFAULT_QUEUE_SIZE;

    private static final int DISPATCH_TIMER_JOB_CONSUMER_THREAD_NUM = Config.job_dispatch_timer_job_thread_num > 0
            ? Config.job_dispatch_timer_job_thread_num : DEFAULT_CONSUMER_THREAD_NUM;

    private static final int DISPATCH_INSERT_THREAD_NUM = Config.job_insert_task_consumer_thread_num > 0
            ? Config.job_insert_task_consumer_thread_num : DEFAULT_CONSUMER_THREAD_NUM;

    private static final int DISPATCH_MTMV_THREAD_NUM = Config.job_mtmv_task_consumer_thread_num > 0
            ? Config.job_mtmv_task_consumer_thread_num : DEFAULT_CONSUMER_THREAD_NUM;

    private static final int DISPATCH_INSERT_TASK_QUEUE_SIZE = normalizeQueueSize(Config.insert_task_queue_size);

    private static final int DISPATCH_MTMV_TASK_QUEUE_SIZE = normalizeQueueSize(Config.mtmv_task_queue_size);

    private static final int STREAMING_CONTROL_THREAD_NUM = Config.job_streaming_task_consumer_thread_num > 0
            ? Config.job_streaming_task_consumer_thread_num : 10;

    private static final int STREAMING_CONTROL_QUEUE_SIZE = normalizeQueueSize(Config.streaming_task_queue_size);

    private final Map<JobType, TaskProcessor> processors = new EnumMap<>(JobType.class);
    private final TaskProcessor streamingTaskProcessor;
    private final ThreadPoolExecutor dispatchExecutor;

    public TaskProcessorGroupManager() {
        this(DISPATCH_TIMER_JOB_CONSUMER_THREAD_NUM, DISPATCH_TIMER_JOB_QUEUE_SIZE);
    }

    TaskProcessorGroupManager(int dispatchThreads, int queueSize) {
        processors.put(JobType.INSERT, new TaskProcessor(DISPATCH_INSERT_THREAD_NUM,
                DISPATCH_INSERT_TASK_QUEUE_SIZE, new CustomThreadFactory("insert-task-execute")));
        processors.put(JobType.MV, new TaskProcessor(DISPATCH_MTMV_THREAD_NUM,
                DISPATCH_MTMV_TASK_QUEUE_SIZE, new CustomThreadFactory("mtmv-task-execute")));
        streamingTaskProcessor = new TaskProcessor(STREAMING_CONTROL_THREAD_NUM,
                STREAMING_CONTROL_QUEUE_SIZE, new CustomThreadFactory("streaming-job-schedule"));

        dispatchExecutor = ThreadPoolManager.newDaemonThreadPool(dispatchThreads, dispatchThreads,
                0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(queueSize),
                new ThreadPoolExecutor.AbortPolicy(), "dispatch-task", true);
        dispatchExecutor.prestartAllCoreThreads();
    }

    public boolean dispatchTimerJob(AbstractJob<?, ?> job) {
        Runnable dispatch = () -> createAndDispatchTasks(job);
        long start = System.nanoTime();
        while (true) {
            try {
                dispatchExecutor.execute(dispatch);
                return true;
            } catch (RejectedExecutionException e) {
                if (!awaitDispatchCapacity(start)) {
                    return false;
                }
            }
        }
    }

    private boolean awaitDispatchCapacity(long start) {
        // Avoid creating a rejection exception on every retry while the queue stays full.
        // Capacity is only a hint. execute() still decides admission, including during shutdown.
        while (!dispatchExecutor.isShutdown() && System.nanoTime() - start < DISPATCH_TIMEOUT_NANOS) {
            if (dispatchExecutor.getQueue().remainingCapacity() > 0) {
                return true;
            }
            try {
                Thread.sleep(DISPATCH_RETRY_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    private void createAndDispatchTasks(AbstractJob<?, ?> job) {
        try {
            if (!job.isReadyForScheduling(null) || !job.isJobRunning()) {
                return;
            }
            List<? extends AbstractTask> tasks = job.commonCreateTasks(TaskType.SCHEDULED, null);
            if (CollectionUtils.isEmpty(tasks)) {
                log.warn("No tasks created for timer job {}, job name {}", job.getJobId(), job.getJobName());
                return;
            }
            for (AbstractTask task : tasks) {
                if (!dispatchTask(task, job.getJobType(), job.getJobConfig())) {
                    try {
                        task.cancel(true);
                    } finally {
                        // A rejected task cannot run and must not block subsequent scheduling.
                        job.getRunningTasks().remove(task);
                    }
                    continue;
                }
                log.info("Dispatched timer job {}, task id {}", job.getJobId(), task.getTaskId());
            }
        } catch (Exception e) {
            log.warn("Failed to dispatch timer job {}", job.getJobId(), e);
        }
    }

    public void shutdown() {
        // Drain accepted timer jobs before closing the processors they submit to.
        ThreadPoolManager.shutdownExecutorService(dispatchExecutor);
        processors.values().forEach(TaskProcessor::shutdown);
        streamingTaskProcessor.shutdown();
    }

    public boolean dispatchTask(AbstractTask task, JobType jobType,
            JobExecutionConfiguration jobExecutionConfiguration) {
        TaskProcessor processor = jobExecutionConfiguration.getExecuteType() == JobExecuteType.STREAMING
                ? streamingTaskProcessor : processors.get(jobType);
        return processor.addTask(task);
    }

    // Preserve the historical power-of-two queue capacities for downstream processors.
    public static int normalizeQueueSize(int size) {
        int queueSize = size - 1;
        if (size < 1) {
            return DEFAULT_QUEUE_SIZE;
        }
        queueSize |= queueSize >>> 1;
        queueSize |= queueSize >>> 2;
        queueSize |= queueSize >>> 4;
        queueSize |= queueSize >>> 8;
        queueSize |= queueSize >>> 16;
        return queueSize + 1;
    }
}
