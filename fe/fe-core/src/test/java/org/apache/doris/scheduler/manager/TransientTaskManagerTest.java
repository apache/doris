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

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.scheduler.exception.JobException;
import org.apache.doris.scheduler.executor.TransientTaskExecutor;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class TransientTaskManagerTest {

    @Test
    public void idleWorkerWaitsWithoutTimeoutAndResumesAfterFailure() throws Exception {
        AtomicReference<Thread> worker = new AtomicReference<>();
        TransientTaskExecutor failed = task(1L);
        Mockito.doAnswer(invocation -> {
            worker.set(Thread.currentThread());
            throw new JobException("expected failure");
        }).when(failed).execute();
        TransientTaskExecutor next = task(2L);
        try (TransientTaskManager manager = new TransientTaskManager()) {
            manager.start(1, 1);
            Assertions.assertEquals(1L, manager.addMemoryTask(failed));
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> manager.getMemoryTaskExecutor(1L) == null
                    && worker.get().getState() == Thread.State.WAITING);
            Assertions.assertTrue(worker.get().isDaemon());
            Assertions.assertTrue(worker.get().getName().startsWith("export-task-consumer-"));
            manager.addMemoryTask(next);
        }
        worker.get().join(TimeUnit.SECONDS.toMillis(5));
        Assertions.assertFalse(worker.get().isAlive());
        Mockito.verify(next).execute();
    }

    @Test
    public void fullQueueRejectsWithoutLeakingAndRecovers() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch drained = new CountDownLatch(1);
        TransientTaskExecutor queued = task(2L);
        Mockito.doAnswer(invocation -> {
            drained.countDown();
            return null;
        }).when(queued).execute();
        TransientTaskExecutor rejected = task(3L);
        TransientTaskManager manager = new TransientTaskManager();
        try (manager) {
            manager.start(1, 1);
            try {
                manager.addMemoryTask(blockingTask(1L, started, release));
                Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
                manager.addMemoryTask(queued);
                Assertions.assertThrows(JobException.class, () -> manager.addMemoryTask(rejected));
                Assertions.assertNull(manager.getMemoryTaskExecutor(3L));
                Assertions.assertSame(queued, manager.getMemoryTaskExecutor(2L));
            } finally {
                release.countDown();
            }
            Assertions.assertTrue(drained.await(5, TimeUnit.SECONDS));
            manager.addMemoryTask(rejected);
        }
        awaitTermination(manager);
        Mockito.verify(queued).execute();
        Mockito.verify(rejected).execute();
    }

    @Test
    public void parallelWorkersDrainAcceptedTasksAndSkipCanceledTasks() throws Exception {
        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        TransientTaskExecutor canceled = task(3L);
        TransientTaskExecutor queued = task(4L);
        TransientTaskManager manager = new TransientTaskManager();
        manager.start(2, 2);
        try (manager) {
            manager.addMemoryTask(blockingTask(1L, started, release));
            manager.addMemoryTask(blockingTask(2L, started, release));
            Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
            manager.addMemoryTask(canceled);
            manager.addMemoryTask(queued);
            manager.cancelMemoryTask(3L);
            Assertions.assertNull(manager.getMemoryTaskExecutor(3L));
        } finally {
            release.countDown();
        }
        awaitTermination(manager);
        Mockito.verify(canceled).cancel();
        Mockito.verify(canceled, Mockito.never()).execute();
        Mockito.verify(queued).execute();
        Assertions.assertNull(manager.getMemoryTaskExecutor(4L));
    }

    @Test
    public void concurrentSubmissionsExecuteOnce() throws Exception {
        List<TransientTaskExecutor> tasks = new ArrayList<>();
        for (long id = 0; id < 32; id++) {
            tasks.add(task(id));
        }
        ExecutorService producers = Executors.newFixedThreadPool(4);
        TransientTaskManager manager = new TransientTaskManager();
        try (manager) {
            manager.start(4, tasks.size());
            List<Future<Long>> submissions = new ArrayList<>();
            for (TransientTaskExecutor task : tasks) {
                submissions.add(producers.submit(() -> manager.addMemoryTask(task)));
            }
            for (int i = 0; i < tasks.size(); i++) {
                Assertions.assertEquals(tasks.get(i).getId(), submissions.get(i).get(5, TimeUnit.SECONDS));
            }
        } finally {
            producers.shutdownNow();
        }
        awaitTermination(manager);
        for (TransientTaskExecutor task : tasks) {
            Mockito.verify(task).execute();
        }
    }

    @Test
    public void closeReturnsWhileTaskIsRunningAndRejectsNewTasks() throws Exception {
        TransientTaskManager manager = new TransientTaskManager();
        TransientTaskExecutor rejected = task(7L);
        Assertions.assertThrows(JobException.class, () -> manager.addMemoryTask(rejected));
        Assertions.assertNull(manager.getMemoryTaskExecutor(7L));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        manager.start(1, 1);
        try {
            manager.addMemoryTask(blockingTask(1L, started, release));
            Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
            Assertions.assertTimeoutPreemptively(Duration.ofSeconds(2), manager::close);
            Assertions.assertNotNull(manager.getMemoryTaskExecutor(1L));
            Assertions.assertThrows(JobException.class, () -> manager.addMemoryTask(rejected));
            Assertions.assertNull(manager.getMemoryTaskExecutor(7L));
        } finally {
            release.countDown();
        }
        awaitTermination(manager);
        Assertions.assertNull(manager.getMemoryTaskExecutor(1L));
        Mockito.verify(rejected, Mockito.never()).execute();
    }

    private static void awaitTermination(TransientTaskManager manager) throws InterruptedException {
        ExecutorService pool = Deencapsulation.getField(manager, "taskPool");
        Assertions.assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }

    private static TransientTaskExecutor task(long id) {
        TransientTaskExecutor task = Mockito.mock(TransientTaskExecutor.class);
        Mockito.when(task.getId()).thenReturn(id);
        return task;
    }

    private static TransientTaskExecutor blockingTask(long id, CountDownLatch started, CountDownLatch release)
            throws JobException {
        TransientTaskExecutor task = task(id);
        Mockito.doAnswer(invocation -> {
            started.countDown();
            release.await(10, TimeUnit.SECONDS);
            return null;
        }).when(task).execute();
        return task;
    }
}
