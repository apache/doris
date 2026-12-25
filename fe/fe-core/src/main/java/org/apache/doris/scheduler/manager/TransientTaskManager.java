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

import org.apache.doris.common.Config;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.scheduler.exception.JobException;
import org.apache.doris.scheduler.executor.TransientTaskExecutor;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class TransientTaskManager implements Closeable {
    private static final Logger LOG = LogManager.getLogger(TransientTaskManager.class);

    private final ConcurrentHashMap<Long, TransientTaskExecutor> taskExecutorMap = new ConcurrentHashMap<>(128);
    private volatile ThreadPoolExecutor taskPool;

    public void start() {
        start(Config.async_task_consumer_thread_num, Config.async_task_queen_size);
    }

    void start(int workerCount, int queueSize) {
        ThreadPoolExecutor pool = ThreadPoolManager.newDaemonThreadPool(
                workerCount, workerCount, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueSize), new ThreadPoolExecutor.AbortPolicy(),
                "export-task-consumer", true);
        pool.prestartAllCoreThreads();
        taskPool = pool;
    }

    public TransientTaskExecutor getMemoryTaskExecutor(Long taskId) {
        return taskExecutorMap.get(taskId);
    }

    public Long addMemoryTask(TransientTaskExecutor executor) throws JobException {
        Long taskId = executor.getId();
        // Env creates the manager on every FE, but starts workers only on the master.
        ThreadPoolExecutor pool = taskPool;
        if (pool == null) {
            throw new JobException("Cannot submit transient task " + taskId + ": executor has not started");
        }
        // Register before submission. Queue only the ID so cancellation can release a pending task immediately.
        taskExecutorMap.put(taskId, executor);
        try {
            pool.execute(() -> executeTask(taskId));
        } catch (RejectedExecutionException e) {
            taskExecutorMap.remove(taskId, executor);
            String reason = pool.isShutdown() ? "executor is shut down" : "queue is full";
            throw new JobException("Cannot submit transient task " + taskId + ": " + reason, e);
        }
        LOG.info("add memory task, taskId: {}", taskId);
        return taskId;
    }

    private void executeTask(Long taskId) {
        TransientTaskExecutor executor = taskExecutorMap.get(taskId);
        if (executor == null) {
            return;
        }
        try {
            executor.execute();
        } catch (JobException e) {
            LOG.warn("Memory task execute failed, taskId: {}", taskId, e);
        } finally {
            removeMemoryTask(taskId);
        }
    }

    public void cancelMemoryTask(Long taskId) throws JobException {
        TransientTaskExecutor transientTaskExecutor = taskExecutorMap.remove(taskId);
        if (transientTaskExecutor != null) {
            transientTaskExecutor.cancel();
        }
    }

    public void removeMemoryTask(Long taskId) {
        taskExecutorMap.remove(taskId);
        LOG.info("remove memory task, taskId: {}", taskId);
    }

    @Override
    public void close() {
        ThreadPoolExecutor pool = taskPool;
        if (pool != null) {
            pool.shutdown();
        }
    }
}
