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

package org.apache.doris.scheduler.manager;

import org.apache.doris.scheduler.disruptor.TaskDisruptor;
import org.apache.doris.scheduler.exception.JobException;
import org.apache.doris.scheduler.executor.TransientTaskExecutor;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

public class TransientTaskManager {
    private static final Logger LOG = LogManager.getLogger(TransientTaskManager.class);
    private final ConcurrentHashMap<Long, Registration> taskExecutorMap = new ConcurrentHashMap<>(128);

    private static final class Registration {
        private final TransientTaskExecutor executor;
        private final AtomicBoolean cancelled = new AtomicBoolean();

        private Registration(TransientTaskExecutor executor) {
            this.executor = executor;
        }
    }

    /**
     * Producer and Consumer model
     * disruptor is used to handle task
     * disruptor will start a thread pool to handle task
     */
    private TaskDisruptor disruptor;

    public TransientTaskManager() {
        disruptor = new TaskDisruptor();
    }

    public void start() {
        disruptor.start();
    }

    public TransientTaskExecutor getMemoryTaskExecutor(Long taskId) {
        Registration registration = taskExecutorMap.get(taskId);
        return registration == null || registration.cancelled.get() ? null : registration.executor;
    }

    public Long addMemoryTask(TransientTaskExecutor executor) throws JobException {
        Long taskId = executor.getId();
        Registration registration = new Registration(executor);
        if (taskExecutorMap.putIfAbsent(taskId, registration) != null) {
            throw new JobException("Duplicate transient task id: " + taskId);
        }
        // Register before publication so consumers can resolve the task; undo only this registration on failure.
        try {
            disruptor.tryPublishTask(taskId);
        } catch (JobException | RuntimeException e) {
            taskExecutorMap.remove(taskId, registration);
            throw new JobException("Failed to publish transient task " + taskId + ": " + e.getMessage(), e);
        }
        LOG.info("add memory task, taskId: {}", taskId);
        return taskId;
    }

    public void cancelMemoryTask(TransientTaskExecutor executor) throws JobException {
        // An event still in the ring owns this ID until a worker retires it.
        Registration registration = taskExecutorMap.get(executor.getId());
        if (registration != null && registration.executor == executor
                && registration.cancelled.compareAndSet(false, true)) {
            executor.cancel();
        }
    }

    public void executeMemoryTask(Long taskId) throws JobException {
        Registration registration = taskExecutorMap.get(taskId);
        if (registration == null) {
            LOG.info("Memory task executor is null, task id: {}", taskId);
            return;
        }
        try {
            if (!registration.cancelled.get()) {
                registration.executor.execute();
            }
        } finally {
            taskExecutorMap.remove(taskId, registration);
        }
    }
}
