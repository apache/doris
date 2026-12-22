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

package org.apache.doris.cdcclient.common;

import static org.apache.doris.cdcclient.service.CdcTaskScheduler.TaskPhase.JOB_INCREMENTAL;
import static org.apache.doris.cdcclient.service.CdcTaskScheduler.TaskPhase.JOB_SNAPSHOT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.doris.cdcclient.service.CdcTaskScheduler;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class CdcTaskSchedulerTest {
    @Test
    void incrementalRunsWhileSnapshotWorkerIsOccupied() throws Exception {
        CountDownLatch snapshotStarted = new CountDownLatch(1);
        CountDownLatch releaseSnapshot = new CountDownLatch(1);
        try (CdcTaskScheduler scheduler = new CdcTaskScheduler(resources(), 1, 1)) {
            CompletableFuture<Void> snapshot =
                    scheduler.submit(
                            "snapshot-job",
                            "snapshot",
                            JOB_SNAPSHOT,
                            () -> {
                                snapshotStarted.countDown();
                                await(releaseSnapshot);
                            });
            try {
                await(snapshotStarted);
                scheduler.submit("second", "queued", JOB_SNAPSHOT, () -> {});
                assertTrue(scheduler.getResourceWaitReason("queued").contains(JOB_SNAPSHOT.name()));
                assertThrows(
                        RejectedExecutionException.class,
                        () -> scheduler.submit("third", "full", JOB_SNAPSHOT, () -> {}));
                scheduler
                        .submit("incremental-job", "incremental", JOB_INCREMENTAL, () -> {})
                        .get(5, TimeUnit.SECONDS);
                assertFalse(snapshot.isDone());
            } finally {
                releaseSnapshot.countDown();
            }
            snapshot.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void waitingSnapshotsResumeInOrderWithoutResubmittingTasks() throws Exception {
        CdcResourceManager resources = new CdcResourceManager(288L * 1024 * 1024, new Properties());
        List<String> order = new CopyOnWriteArrayList<>();
        AtomicInteger executions = new AtomicInteger();
        try (var holder = resources.newSnapshotQuota("holder");
                var scheduler = new CdcTaskScheduler(resources, 3)) {
            assertEquals(1, holder.tryReserveSlots(1));
            var results = new ArrayList<CompletableFuture<Void>>();
            for (String taskId : List.of("a", "b", "c")) {
                AtomicReference<Thread> worker = new AtomicReference<>();
                results.add(scheduler.submit(taskId, taskId, JOB_SNAPSHOT, () -> {
                    worker.set(Thread.currentThread());
                    executions.incrementAndGet();
                    try (var quota = resources.newSnapshotQuota(taskId)) {
                        assertEquals(1, quota.reserveSlots(16, taskId));
                        assertEquals("", scheduler.getResourceWaitReason(taskId));
                        order.add(taskId);
                    }
                }));
                Awaitility.await().atMost(Duration.ofSeconds(5))
                        .until(() -> scheduler.getResourceWaitReason(taskId).contains("reader memory quota")
                                && worker.get().getState() == Thread.State.WAITING);
            }
            holder.close();
            CompletableFuture.allOf(results.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
            assertEquals(List.of("a", "b", "c"), order);
            assertEquals(3, executions.get());
        }
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void waitingSnapshotTakesAdditionalFreeSlotsWithoutWaitingForAllSplits() throws Exception {
        var resources = resources();
        try (var holder = resources.newSnapshotQuota("holder");
                var scheduler = new CdcTaskScheduler(resources, 1)) {
            assertEquals(3, holder.tryReserveSlots(16));
            var waiting = scheduler.submit("job", "waiting", JOB_SNAPSHOT, () -> {
                try (var quota = resources.newSnapshotQuota("job")) {
                    assertEquals(3, quota.reserveSlots(16, "waiting"));
                }
            });
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> resources.isWaitingForSnapshot("waiting"));
            holder.close();
            waiting.get(5, TimeUnit.SECONDS);
        }
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void cancellingQuotaWaitFreesWorkerAndLeavesOtherReadersAlone() throws Exception {
        CdcResourceManager resources = new CdcResourceManager(288L * 1024 * 1024, new Properties());
        try (var occupying = resources.newSnapshotQuota("holder");
                var scheduler = new CdcTaskScheduler(resources, 1, 1)) {
            assertEquals(1, occupying.tryReserveSlots(1));
            var waiting = scheduler.submit("snapshot", "waiting", JOB_SNAPSHOT, () -> {
                try (var quota = resources.newSnapshotQuota("snapshot")) {
                    quota.reserveSlots(1, "waiting");
                }
            });
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> scheduler.getResourceWaitReason("waiting").contains("reader memory quota"));
            var next = scheduler.submit("next", "queued", JOB_SNAPSHOT, () -> {});
            assertTrue(scheduler.getResourceWaitReason("queued").contains(JOB_SNAPSHOT.name()));
            assertThrows(RejectedExecutionException.class,
                    () -> scheduler.submit("snapshot", "full", JOB_SNAPSHOT, () -> {}));
            assertFalse(waiting.isDone());
            scheduler.submit("stream", "stream", JOB_INCREMENTAL, () -> {}).get(5, TimeUnit.SECONDS);
            scheduler.cancel("snapshot", "waiting");
            next.get(5, TimeUnit.SECONDS);
            assertTrue(waiting.isCancelled());
            assertFalse(resources.isWaitingForSnapshot("waiting"));
            assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
        }
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void newTaskSupersedesOnlyUnpreparedSnapshotsOfTheSameJob() throws Exception {
        CdcResourceManager resources = resources();
        CountDownLatch prepared = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        try (var occupied = resources.newSnapshotQuota("holder");
                var scheduler = new CdcTaskScheduler(resources, 2)) {
            occupied.tryReserveSlots(Integer.MAX_VALUE);
            var waiting = scheduler.submit("job", "10", JOB_SNAPSHOT, () -> {
                try (var quota = resources.newSnapshotQuota("job")) {
                    quota.reserveSlots(1, "10");
                }
            });
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> scheduler.getResourceWaitReason("10").contains("reader memory quota"));
            scheduler.submit("other", "11", JOB_SNAPSHOT, () -> {}).get(5, TimeUnit.SECONDS);
            assertFalse(waiting.isDone());

            var successor = scheduler.submit("job", "12", JOB_SNAPSHOT, () -> {
                scheduler.onReaderPrepared("12");
                prepared.countDown();
                await(finish);
            });
            try {
                await(prepared);
                assertTrue(waiting.isCancelled());
                assertEquals("", scheduler.getResourceWaitReason("10"));
                // FE can start the next round before the last commit RPC returns.
                scheduler.submit("job", "13", JOB_INCREMENTAL, () -> {}).get(5, TimeUnit.SECONDS);
                assertFalse(successor.isDone());
            } finally {
                finish.countDown();
            }
            successor.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void delayedOlderRequestCannotEvictNewerSnapshot() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (var scheduler = new CdcTaskScheduler(resources(), 1)) {
            var current = scheduler.submit("job", "10", JOB_SNAPSHOT, () -> {
                started.countDown();
                await(release);
            });
            try {
                await(started);
                assertThrows(RejectedExecutionException.class,
                        () -> scheduler.submit("job", "9", JOB_SNAPSHOT, () -> {}));
            } finally {
                release.countDown();
            }
            current.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void duplicateRunningTaskSharesResultWithoutExecutingAgain() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();
        try (CdcTaskScheduler scheduler = new CdcTaskScheduler(resources(), 2, 8)) {
            CompletableFuture<Void> first =
                    scheduler.submit(
                            "job",
                            "task",
                            JOB_SNAPSHOT,
                            () -> {
                                executions.incrementAndGet();
                                started.countDown();
                                await(release);
                            });
            try {
                await(started);
                CompletableFuture<Void> duplicate =
                        scheduler.submit("job", "task", JOB_SNAPSHOT, executions::incrementAndGet);
                assertSame(first, duplicate);
            } finally {
                release.countDown();
            }
            first.get(5, TimeUnit.SECONDS);
            assertEquals(1, executions.get());
        }
    }

    @Test
    void cancelledQueuedTaskNeverRunsAndFreesQueueCapacity() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger cancelledExecutions = new AtomicInteger();
        try (CdcTaskScheduler scheduler = new CdcTaskScheduler(resources(), 1, 1)) {
            CompletableFuture<Void> running =
                    scheduler.submit(
                            "running-job",
                            "running",
                            JOB_SNAPSHOT,
                            () -> {
                                started.countDown();
                                await(release);
                            });
            CompletableFuture<Void> afterCancellation;
            try {
                await(started);
                CompletableFuture<Void> queued =
                        scheduler.submit(
                                "queued-job",
                                "queued",
                                JOB_SNAPSHOT,
                                cancelledExecutions::incrementAndGet);
                assertSame(
                        queued,
                        scheduler.submit(
                                "queued-job",
                                "queued",
                                JOB_SNAPSHOT,
                                cancelledExecutions::incrementAndGet));
                assertThrows(
                        RejectedExecutionException.class,
                        () -> scheduler.submit("full-job", "full", JOB_SNAPSHOT, () -> {}));
                scheduler.cancel("queued-job", "queued");
                assertTrue(queued.isCancelled());
                afterCancellation = scheduler.submit("next-job", "next", JOB_SNAPSHOT, () -> {});
            } finally {
                release.countDown();
            }
            running.get(5, TimeUnit.SECONDS);
            afterCancellation.get(5, TimeUnit.SECONDS);
            assertEquals(0, cancelledExecutions.get());
        }
    }

    @Test
    void closeCancelsQueuedTasksInterruptsRunningTaskAndRejectsSubmissions() throws Exception {
        CdcResourceManager resources = resources();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger queuedExecutions = new AtomicInteger();
        try (CdcTaskScheduler scheduler = new CdcTaskScheduler(resources, 1, 8)) {
            CompletableFuture<Void> running =
                    scheduler.submit(
                            "running-job",
                            "running",
                            JOB_INCREMENTAL,
                            () -> {
                                started.countDown();
                                try {
                                    assertTrue(release.await(5, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    interrupted.countDown();
                                }
                            });
            try {
                await(started);
                CompletableFuture<Void> queued =
                        scheduler.submit(
                                "queued-job",
                                "queued",
                                JOB_INCREMENTAL,
                                queuedExecutions::incrementAndGet);
                scheduler.close();
                await(interrupted);
                assertTrue(running.isCancelled());
                assertTrue(queued.isCancelled());
                assertEquals(0, queuedExecutions.get());
                assertThrows(
                        RejectedExecutionException.class,
                        () -> scheduler.submit("new-job", "new", JOB_SNAPSHOT, () -> {}));
            } finally {
                release.countDown();
            }
        }
    }

    private static CdcResourceManager resources() {
        return new CdcResourceManager(4096L * 1024 * 1024, new Properties());
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
