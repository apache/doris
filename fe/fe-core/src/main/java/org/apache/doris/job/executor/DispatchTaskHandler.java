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

package org.apache.doris.job.executor;

import org.apache.doris.job.base.AbstractJob;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.common.JobType;
import org.apache.doris.job.common.TaskType;
import org.apache.doris.job.disruptor.TimerJobEvent;
import org.apache.doris.job.extensions.insert.InsertJob;
import org.apache.doris.job.task.AbstractTask;

import com.lmax.disruptor.WorkHandler;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.collections4.CollectionUtils;

import java.util.List;
import java.util.Map;

/**
 * dispatch timer job to task disruptor
 * when job is ready for scheduling and job status is running
 * we will create task and publish to task disruptor @see DefaultTaskExecutorHandler
 */
@Log4j2
public class DispatchTaskHandler<T extends AbstractJob> implements WorkHandler<TimerJobEvent<T>> {

    private final Map<JobType, TaskProcessor> disruptorMap;

    private final TaskProcessor streamingTaskProcessor;

    public DispatchTaskHandler(Map<JobType, TaskProcessor> disruptorMap, TaskProcessor streamingTaskProcessor) {
        this.disruptorMap = disruptorMap;
        this.streamingTaskProcessor = streamingTaskProcessor;
    }


    @Override
    public void onEvent(TimerJobEvent<T> event) {
        try {
            log.info("dispatch timer job, job id is {}, job name is {}", event.getJob().getJobId(),
                    event.getJob().getJobName());
            if (null == event.getJob()) {
                log.info("job is null,may be job is deleted, ignore");
                return;
            }
            if (event.getJob().isReadyForScheduling(null) && event.getJob().isJobRunning()) {
                List<? extends AbstractTask> tasks = event.getJob().commonCreateTasks(TaskType.SCHEDULED, null);
                if (CollectionUtils.isEmpty(tasks)) {
                    log.warn("job is ready for scheduling, but create task is empty, skip scheduler,"
                                    + "job id is {}," + " job name is {}", event.getJob().getJobId(),
                            event.getJob().getJobName());
                    return;
                }
                JobType jobType = event.getJob().getJobType();
                TaskProcessor processor = event.getJob().getJobConfig().getExecuteType() == JobExecuteType.STREAMING
                        ? streamingTaskProcessor : disruptorMap.get(jobType);
                for (AbstractTask task : tasks) {
                    if (!processor.addTask(task)) {
                        if (event.getJob() instanceof InsertJob
                                && ((InsertJob) event.getJob()).isImmediateS3Job()) {
                            // The one-time S3 claim is durable and cannot be retried.
                            task.onFail(event.getJob().formatMsgWhenExecuteQueueFull(task.getTaskId()));
                            continue;
                        }
                        try {
                            task.cancel(true);
                        } finally {
                            // A rejected task cannot run and must not block subsequent scheduling.
                            event.getJob().getRunningTasks().remove(task);
                        }
                        continue;
                    }
                    log.info("dispatch timer job success, job id is {},  task id is {}",
                            event.getJob().getJobId(), task.getTaskId());
                }
            }
        } catch (Exception e) {
            log.warn("dispatch timer job error, task id is {}", event.getJob().getJobId(), e);
        }
    }
}
