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

package org.apache.doris.cdcclient.service;

import org.apache.doris.cdcclient.common.CdcResourceManager;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import com.google.common.primitives.Longs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Runs each phase in its own bounded pool so waiting snapshots cannot block incremental tasks. */
public final class CdcTaskScheduler implements AutoCloseable {
    public enum TaskPhase {
        JOB_SNAPSHOT,
        JOB_INCREMENTAL
    }

    private static final Logger LOG = LoggerFactory.getLogger(CdcTaskScheduler.class);
    private static final int QUEUE_CAPACITY = 128;
    private final CdcResourceManager resources;
    private final ThreadPoolExecutor snapshotExecutor;
    private final ThreadPoolExecutor incrementalExecutor;
    private final Map<String, Task> tasks = new HashMap<>();
    private volatile boolean closed;

    private final class Task implements Runnable {
        private final String jobId;
        private final String taskId;
        private final TaskPhase phase;
        private final Runnable action;
        private final CompletableFuture<Void> result = new CompletableFuture<>();
        private boolean readerPrepared;
        private Thread executionThread;

        private Task(String jobId, String taskId, TaskPhase phase, Runnable action) {
            this.jobId = jobId;
            this.taskId = taskId;
            this.phase = phase;
            this.action = action;
        }

        @Override
        public void run() {
            runTask(this);
        }
    }

    public CdcTaskScheduler(CdcResourceManager resources, int workers) {
        this(resources, workers, QUEUE_CAPACITY);
    }

    public CdcTaskScheduler(CdcResourceManager resources, int workers, int queueCapacity) {
        this.resources = resources;
        snapshotExecutor = createTaskExecutor(workers, queueCapacity, "cdc-snapshot-task");
        incrementalExecutor = createTaskExecutor(workers, queueCapacity, "cdc-incremental-task");
    }

    private static ThreadPoolExecutor createTaskExecutor(
            int workers, int queueCapacity, String name) {
        return new ThreadPoolExecutor(
                workers,
                workers,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(queueCapacity),
                runnable -> new Thread(runnable, name));
    }

    public synchronized CompletableFuture<Void> submit(
            String jobId, String taskId, TaskPhase phase, Runnable action) {
        Task previous = tasks.get(taskId);
        if (previous != null) {
            return previous.result;
        }

        Task taskToCancel = findTaskToCancel(jobId, taskId);
        Task task = new Task(jobId, taskId, phase, action);
        ThreadPoolExecutor executor = getTaskExecutor(phase);
        // runTask takes this lock before starting. A rejected submission leaves no registration.
        try {
            executor.execute(task);
        } catch (RejectedExecutionException full) {
            LOG.info(
                    "Rejected CDC task, jobId={}, taskId={}, phase={}, closed={}",
                    jobId,
                    taskId,
                    phase,
                    closed);
            throw new RejectedExecutionException("CDC task queue is full or closed", full);
        }
        tasks.put(taskId, task);
        // Keep the previous task running if the executor rejects the new one.
        if (taskToCancel != null) {
            cancel(taskToCancel);
        }
        return task.result;
    }

    private Task findTaskToCancel(String jobId, String taskId) {
        Long incomingId = Longs.tryParse(taskId);
        Task taskToCancel = null;
        for (Task active : tasks.values()) {
            if (!active.jobId.equals(jobId) || active.result.isDone()) {
                continue;
            }
            // FE allocates increasing task IDs, but requests can arrive out of order.
            Long activeId = Longs.tryParse(active.taskId);
            if (activeId != null && incomingId != null && incomingId < activeId) {
                throw new RejectedExecutionException(
                        "Stale CDC task " + taskId + ", newer task " + activeId + " is active");
            }
            // The next round can start before a prepared task's commit RPC returns.
            if (!active.readerPrepared) {
                taskToCancel = active;
            }
        }
        return taskToCancel;
    }

    synchronized CompletableFuture<Void> submitStream(
            String jobId, String taskId, TaskPhase phase, Runnable action) {
        // Each HTTP request owns its output stream and needs its own execution.
        if (tasks.containsKey(taskId)) {
            throw new RejectedExecutionException("CDC task already active: " + taskId);
        }
        return submit(jobId, taskId, phase, action);
    }

    synchronized String getStreamWaitReason(String taskId, CompletableFuture<Void> result) {
        Task task = tasks.get(taskId);
        return task != null && task.result == result && !result.isDone()
                ? getResourceWaitReason(taskId)
                : "";
    }

    synchronized void cancelStream(String taskId, CompletableFuture<Void> result) {
        Task task = tasks.get(taskId);
        if (task != null && task.result == result && !result.isDone()) {
            cancel(task);
        }
    }

    private ThreadPoolExecutor getTaskExecutor(TaskPhase phase) {
        return phase == TaskPhase.JOB_INCREMENTAL ? incrementalExecutor : snapshotExecutor;
    }

    private void runTask(Task task) {
        synchronized (this) {
            task.executionThread = Thread.currentThread();
        }
        try {
            if (task.result.isCancelled()) {
                return;
            }
            task.action.run();
            task.result.complete(null);
        } catch (Throwable failure) {
            task.result.completeExceptionally(failure);
        } finally {
            synchronized (this) {
                task.executionThread = null;
                tasks.remove(task.taskId, task);
            }
        }
    }

    public synchronized void onReaderPrepared(String taskId) {
        Task task = tasks.get(taskId);
        if (task != null) {
            task.readerPrepared = true;
        }
    }

    public synchronized String getResourceWaitReason(String taskId) {
        Task task = tasks.get(taskId);
        if (task == null || task.result.isCancelled()) {
            return "";
        }
        if (resources.isWaitingForSnapshot(taskId)) {
            return resources.getSnapshotQuotaWaitReason();
        }
        if (task.executionThread == null) {
            return "Waiting for a CDC " + task.phase + " task execution slot";
        }
        return "";
    }

    boolean isCancelled(String taskId) {
        return getCancellationSignal(taskId).getAsBoolean();
    }

    public synchronized BooleanSupplier getCancellationSignal(String taskId) {
        Task task = tasks.get(taskId);
        return task == null ? () -> closed : task.result::isCancelled;
    }

    public synchronized void cancel(String jobId, String taskId) {
        for (Task task : new ArrayList<>(tasks.values())) {
            if (task.jobId.equals(jobId) && (taskId == null || task.taskId.equals(taskId))) {
                cancel(task);
            }
        }
    }

    private void cancel(Task task) {
        String reason = getResourceWaitReason(task.taskId);
        if (!reason.isEmpty()) {
            LOG.info(
                    "Cancelling waiting CDC task, jobId={}, taskId={}, phase={}, reason={}",
                    task.jobId,
                    task.taskId,
                    task.phase,
                    reason);
        }
        task.result.cancel(false);
        if (task.executionThread != null) {
            task.executionThread.interrupt();
        } else if (getTaskExecutor(task.phase).remove(task)) {
            tasks.remove(task.taskId, task);
        }
        // A worker that already dequeued the task will observe cancellation and remove its
        // registration.
    }

    @Override
    public synchronized void close() {
        closed = true;
        for (Task task : new ArrayList<>(tasks.values())) {
            cancel(task);
        }
        tasks.clear();
        snapshotExecutor.shutdown();
        incrementalExecutor.shutdown();
    }
}
