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

package org.apache.doris.datasource;

import org.apache.doris.common.UserException;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;

import com.google.common.collect.LinkedListMultimap;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class SplitProducerTest {
    @Test
    void producingThenWaitingDoesNotKeepResubmitting() throws Exception {
        Fixture fixture = new Fixture(1, 3);
        ManualExecutor executor = new ManualExecutor();
        CompletableFuture<Void> dependency = new CompletableFuture<>();
        RecordingSource source = new RecordingSource(1, 0, 2) {
            private boolean first = true;
            private boolean paused;

            @Override
            public CompletableFuture<Void> isBlocked() {
                return paused ? dependency : null;
            }

            @Override
            public List<Split> getNextBatch() throws IOException {
                paused = first;
                first = false;
                return super.getNextBatch();
            }
        };
        fixture.start(executor, source);
        executor.runUntilIdle();
        Assertions.assertEquals(1, fixture.assignment.getAssignedSplits(fixture.backend).size());
        Assertions.assertEquals(0, fixture.completions.get());
        dependency.complete(null);
        executor.runUntilIdle();
        Assertions.assertEquals(Arrays.asList(0L, 2L), identities(fixture.source().getNextBatch(2)));
        Assertions.assertEquals(1, fixture.completions.get());
    }

    @Test
    void asynchronousMetadataWaitReleasesWorkerAndResumesOnCompletion() throws Exception {
        Fixture fixture = new Fixture(1, 3);
        ManualExecutor executor = new ManualExecutor();
        CompletableFuture<Void> dependency = new CompletableFuture<>();
        RecordingSource source = new RecordingSource(1, 0) {
            private boolean awaiting = true;

            @Override
            public CompletableFuture<Void> isBlocked() {
                return awaiting ? dependency : null;
            }

            @Override
            public List<Split> getNextBatch() throws IOException {
                awaiting = false;
                return super.getNextBatch();
            }
        };
        fixture.start(executor, source);
        executor.runUntilIdle();
        Assertions.assertEquals(0, fixture.completions.get());
        Assertions.assertTrue(fixture.assignment.getAssignedSplits(fixture.backend).isEmpty());
        dependency.complete(null);
        executor.runUntilIdle();
        Assertions.assertEquals(Collections.singletonList(0L), identities(fixture.source().getNextBatch(1)));
        Assertions.assertEquals(1, fixture.completions.get());
    }

    @Test
    void metadataCompletionRacingEmptyReadDoesNotBecomeEndOfInput() throws Exception {
        Fixture fixture = new Fixture(1, 3);
        ManualExecutor executor = new ManualExecutor();
        RecordingSource source = new RecordingSource(1, 0) {
            private final CompletableFuture<Void> dependency = new CompletableFuture<>();
            private CompletableFuture<Void> blocked;
            private boolean first = true;

            @Override
            public CompletableFuture<Void> isBlocked() {
                return blocked;
            }

            @Override
            public List<Split> getNextBatch() throws IOException {
                if (first) {
                    first = false;
                    blocked = dependency;
                    dependency.complete(null);
                    return Collections.emptyList();
                }
                blocked = null;
                return super.getNextBatch();
            }
        };
        fixture.start(executor, source);
        executor.runUntilIdle();
        Assertions.assertEquals(Collections.singletonList(0L), identities(fixture.source().getNextBatch(1)));
        Assertions.assertEquals(1, fixture.completions.get());
    }

    @Test
    void metadataFailureWakesProducerAndReachesConsumer() throws Exception {
        Fixture fixture = new Fixture(1, 3);
        ManualExecutor executor = new ManualExecutor();
        CompletableFuture<Void> dependency = new CompletableFuture<>();
        RecordingSource source = new RecordingSource(1, 0) {
            @Override
            public CompletableFuture<Void> isBlocked() {
                return dependency;
            }
        };
        fixture.start(executor, source);
        executor.runUntilIdle();
        dependency.completeExceptionally(new IllegalStateException("metadata failed"));
        executor.runUntilIdle();
        Assertions.assertTrue(Assertions.assertThrows(UserException.class,
                () -> fixture.source().getNextBatch(1)).getMessage().contains("metadata failed"));
        Assertions.assertEquals(1, source.closeCalls.get());
        Assertions.assertEquals(1, fixture.completions.get());
    }

    @Test
    void closingOneBackendResumesTheOtherBoundedQueue() throws Exception {
        Backend closed = new Backend(1, "closed", 0);
        Backend live = new Backend(2, "live", 0);
        FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
        Mockito.when(policy.numBackends()).thenReturn(2);
        Mockito.when(policy.computeScanRangeAssignment(Mockito.anyList())).thenAnswer(call -> {
            Multimap<Backend, Split> assigned = LinkedListMultimap.create();
            for (Split split : call.<List<Split>>getArgument(0)) {
                assigned.put(split.getStart() < 2 ? closed : live, split);
            }
            return assigned;
        });
        SplitAssignment assignment = new SplitAssignment(policy, Mockito.mock(SplitGenerator.class),
                (backend, properties, split, keys, admission) -> new TScanRangeLocations().setLocations(
                        Collections.singletonList(new TScanRangeLocation().setBackendId(split.getStart()))),
                Collections.emptyMap(), Collections.emptyList(), true, 4, 1);
        RecordingSource source = new RecordingSource(4, 0, 1, 2, 3);
        new SplitProducer(assignment, Runnable::run, source, failure -> {
            Assertions.assertNull(failure);
            assignment.finishSchedule();
        }).start();
        new SplitSource(closed, assignment, 1000).close();
        SplitSource consumer = new SplitSource(live, assignment, 1000);
        List<TScanRangeLocations> ranges = consumer.getNextBatch(2);
        Assertions.assertEquals(2, ranges.size());
        Assertions.assertEquals(2, ranges.get(0).getLocations().get(0).getBackendId());
        Assertions.assertEquals(3, ranges.get(1).getLocations().get(0).getBackendId());
        Assertions.assertTrue(consumer.getNextBatch(1).isEmpty());
        Assertions.assertTrue(consumer.isLastBatch());
        Assertions.assertEquals(1, source.closeCalls.get());
        assignment.stop();
    }

    @Test
    void twoScansInitializeOnOneWorkerBeforeAnyConsumerStarts() throws Exception {
        checkTwoScansOnOneWorker(false);
    }

    @Test
    void twoScansCanStartBeforeEitherWaitsOnOneWorker() throws Exception {
        checkTwoScansOnOneWorker(true);
    }

    private void checkTwoScansOnOneWorker(boolean overlap) throws Exception {
        Fixture first = new Fixture(1, 1);
        Fixture second = new Fixture(1, 1);
        ExecutorService worker = Executors.newSingleThreadExecutor();
        ExecutorService planner = Executors.newSingleThreadExecutor();
        RecordingSource firstSource = new RecordingSource(1, 0, 2, 4, 6, 8);
        RecordingSource secondSource = new RecordingSource(1, 10, 12, 14, 16, 18);
        Mockito.doAnswer(call -> {
            first.start(worker, firstSource);
            return null;
        }).when(first.generator).startSplit(Mockito.anyInt());
        Mockito.doAnswer(call -> {
            second.start(worker, secondSource);
            return null;
        }).when(second.generator).startSplit(Mockito.anyInt());
        try {
            Future<?> initialized = planner.submit(() -> {
                if (overlap) {
                    first.assignment.start();
                    second.assignment.start();
                    first.assignment.awaitFirstSplit(5000);
                    second.assignment.awaitFirstSplit(5000);
                } else {
                    first.assignment.init();
                    second.assignment.init();
                }
                return null;
            });
            initialized.get(5, TimeUnit.SECONDS);
            worker.submit(() -> { }).get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(1, first.assignment.getAssignedSplits(first.backend).size());
            Assertions.assertEquals(1, second.assignment.getAssignedSplits(second.backend).size());
            Assertions.assertEquals(Arrays.asList(0L, 2L, 4L, 6L, 8L), drain(first.source(), 2));
            Assertions.assertEquals(Arrays.asList(10L, 12L, 14L, 16L, 18L), drain(second.source(), 1));
            Assertions.assertTrue(firstSource.closed.await(5, TimeUnit.SECONDS));
            Assertions.assertTrue(secondSource.closed.await(5, TimeUnit.SECONDS));
            Assertions.assertEquals(1, firstSource.closeCalls.get());
            Assertions.assertEquals(1, secondSource.closeCalls.get());
        } finally {
            first.assignment.stop();
            second.assignment.stop();
            planner.shutdownNow();
            worker.shutdownNow();
            Assertions.assertTrue(planner.awaitTermination(5, TimeUnit.SECONDS));
            Assertions.assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void partialMultiBackendSubmissionDoesNotReplayOrReassignTheBatch() throws Exception {
        Fixture fixture = new Fixture(2, 1);
        ManualExecutor executor = new ManualExecutor();
        fixture.assignment.addToQueue(Collections.singletonList(split(1)));
        RecordingSource source = new RecordingSource(2, 0, 3);
        fixture.start(executor, source);
        executor.runNext();
        Assertions.assertTrue(executor.tasks.isEmpty());
        Assertions.assertEquals(0, fixture.completions.get());
        Assertions.assertEquals(Collections.singletonList(0L), identities(fixture.source().getNextBatch(1)));
        Assertions.assertTrue(executor.tasks.isEmpty());
        SplitSource other = new SplitSource(fixture.otherBackend, fixture.assignment, 1000);
        Assertions.assertEquals(Collections.singletonList(1L), identities(other.getNextBatch(1)));
        executor.runUntilIdle();
        Assertions.assertEquals(Collections.singletonList(3L), identities(other.getNextBatch(1)));
        Assertions.assertTrue(other.getNextBatch(1).isEmpty());
        Assertions.assertTrue(fixture.source().getNextBatch(1).isEmpty());
        Mockito.verify(fixture.policy, Mockito.times(2)).computeScanRangeAssignment(Mockito.any());
        Assertions.assertEquals(1, fixture.conversions.get(0L));
        Assertions.assertEquals(1, fixture.conversions.get(3L));
        Assertions.assertEquals(1, fixture.completions.get());
        Assertions.assertEquals(1, source.closeCalls.get());
    }

    @Test
    void capacityReleasedBeforeTheProducerSuspendsIsNotLost() throws Exception {
        Fixture fixture = new Fixture(1, 1);
        fixture.assignment = Mockito.spy(fixture.assignment);
        fixture.assignment.addToQueue(Collections.singletonList(split(0)));
        SplitSource consumer = fixture.source();
        Mockito.doAnswer(call -> {
            boolean offered = (boolean) call.callRealMethod();
            if (!offered) {
                Assertions.assertEquals(Collections.singletonList(0L), identities(consumer.getNextBatch(1)));
            }
            return offered;
        }).when(fixture.assignment).offerBatch(Mockito.any(), Mockito.any(), Mockito.any());
        ManualExecutor executor = new ManualExecutor();
        RecordingSource source = new RecordingSource(1, 2);
        fixture.start(executor, source);
        executor.runNext();
        Assertions.assertEquals(1, executor.tasks.size());
        executor.runUntilIdle();
        Assertions.assertEquals(Collections.singletonList(2L), identities(consumer.getNextBatch(1)));
        Assertions.assertTrue(consumer.getNextBatch(1).isEmpty());
        Assertions.assertEquals(1, source.closeCalls.get());
    }

    @Test
    void cancellationClosesASuspendedProducerWithoutAConsumer() throws Exception {
        Fixture fixture = new Fixture(1, 1);
        fixture.assignment.addToQueue(Collections.singletonList(split(0)));
        ManualExecutor executor = new ManualExecutor();
        RecordingSource source = new RecordingSource(1, 2);
        fixture.start(executor, source);
        executor.runNext();
        Assertions.assertTrue(executor.tasks.isEmpty());
        Assertions.assertEquals(0, source.closeCalls.get());
        fixture.assignment.stop();
        executor.runUntilIdle();
        Assertions.assertEquals(1, source.closeCalls.get());
        Assertions.assertEquals(1, fixture.completions.get());
        Assertions.assertTrue(fixture.source().getNextBatch(1).isEmpty());
        fixture.assignment.stop();
        Assertions.assertTrue(executor.tasks.isEmpty());
    }

    @Test
    void stopRemovesQueuedProducerAndKeepsLateFetchAtEof() throws Exception {
        Fixture fixture = new Fixture(1, 1);
        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(1);
        try {
            executor.execute(() -> {
                blockerStarted.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
            });
            Assertions.assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));

            RecordingSource source = new RecordingSource(1, 0);
            new SplitProducer(fixture.assignment, executor, source, error -> fixture.completed.countDown()).start();
            Assertions.assertEquals(1, executor.getQueue().size());

            fixture.assignment.stop();
            fixture.assignment.setException(new UserException("late producer error"));
            Assertions.assertTrue(fixture.completed.await(5, TimeUnit.SECONDS));
            Assertions.assertTrue(executor.getQueue().isEmpty());
            Assertions.assertEquals(1, source.closeCalls.get());
            Assertions.assertTrue(fixture.source().getNextBatch(1).isEmpty());
        } finally {
            release.countDown();
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void cancellationDoesNotCloseTheSourceDuringAnActiveRead() throws Exception {
        Fixture fixture = new Fixture(1, 1);
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finishClose = new CountDownLatch(1);
        RecordingSource source = new RecordingSource(1, 0) {
            @Override
            public List<Split> getNextBatch() throws IOException {
                reading.countDown();
                // Keep the read active until the test explicitly releases it, even after cancellation.
                Assertions.assertTrue(Uninterruptibles.awaitUninterruptibly(release, 5, TimeUnit.SECONDS));
                return super.getNextBatch();
            }

            @Override
            public void close() {
                super.close();
                // source.closed signals close entry, before the producer invokes its completion callback.
                Assertions.assertTrue(Uninterruptibles.awaitUninterruptibly(finishClose, 5, TimeUnit.SECONDS));
            }
        };
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            fixture.start(executor, source);
            Assertions.assertTrue(reading.await(5, TimeUnit.SECONDS));
            fixture.assignment.stop();
            Assertions.assertEquals(0, source.closeCalls.get());
            release.countDown();
            Assertions.assertTrue(source.closed.await(5, TimeUnit.SECONDS));
            Assertions.assertEquals(0, fixture.completions.get());
            finishClose.countDown();
            Assertions.assertTrue(fixture.completed.await(5, TimeUnit.SECONDS));
            Assertions.assertEquals(1, source.closeCalls.get());
            Assertions.assertEquals(1, fixture.completions.get());
        } finally {
            release.countDown();
            finishClose.countDown();
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void rejectedCancellationCleanupStillClosesWithoutAddingAnError() throws Exception {
        Fixture fixture = new Fixture(1, 1);
        fixture.assignment.addToQueue(Collections.singletonList(split(0)));
        ManualExecutor executor = new ManualExecutor();
        RecordingSource source = new RecordingSource(1, 2);
        fixture.start(executor, source);
        executor.runNext();
        executor.reject = true;
        fixture.assignment.stop();
        Assertions.assertEquals(1, source.closeCalls.get());
        Assertions.assertEquals(1, fixture.completions.get());
        Assertions.assertTrue(fixture.source().getNextBatch(1).isEmpty());
    }

    @Test
    void rejectedInitialSubmissionPublishesFailureAndClosesTheSource() throws Exception {
        Fixture fixture = new Fixture(1, 1);
        ManualExecutor executor = new ManualExecutor();
        executor.reject = true;
        RecordingSource source = new RecordingSource(1, 0);
        fixture.start(executor, source);
        UserException failure = Assertions.assertThrows(UserException.class,
                () -> fixture.assignment.getAssignedSplits(fixture.backend));
        Assertions.assertInstanceOf(RejectedExecutionException.class, failure.getCause());
        Assertions.assertEquals(1, source.closeCalls.get());
        Assertions.assertEquals(1, fixture.completions.get());
    }

    @Test
    void rejectedResumptionClosesThePendingSource() throws Exception {
        Fixture fixture = new Fixture(1, 1);
        fixture.assignment.addToQueue(Collections.singletonList(split(0)));
        ManualExecutor executor = new ManualExecutor();
        RecordingSource source = new RecordingSource(1, 2);
        fixture.start(executor, source);
        executor.runNext();
        executor.reject = true;
        UserException failure = Assertions.assertThrows(UserException.class, () -> {
            SplitSource consumer = fixture.source();
            consumer.getNextBatch(1);
            consumer.getNextBatch(1);
        });
        Assertions.assertInstanceOf(RejectedExecutionException.class, failure.getCause());
        Assertions.assertEquals(1, source.closeCalls.get());
        Assertions.assertEquals(1, fixture.completions.get());
    }

    @Test
    void sourceFailureWakesOtherSuspendedProducers() throws Exception {
        Fixture fixture = new Fixture(1, 1);
        fixture.assignment.addToQueue(Collections.singletonList(split(0)));
        ManualExecutor executor = new ManualExecutor();
        RecordingSource pending = new RecordingSource(1, 2);
        fixture.start(executor, pending);
        executor.runNext();
        RecordingSource failed = new RecordingSource(1) {
            @Override
            public List<Split> getNextBatch() throws IOException {
                throw new IOException("listing failed");
            }
        };
        fixture.start(executor, failed);
        executor.runUntilIdle();
        UserException failure = Assertions.assertThrows(UserException.class,
                () -> fixture.assignment.getAssignedSplits(fixture.backend));
        Assertions.assertInstanceOf(IOException.class, failure.getCause());
        Assertions.assertEquals(1, pending.closeCalls.get());
        Assertions.assertEquals(1, failed.closeCalls.get());
        Assertions.assertEquals(2, fixture.completions.get());
    }

    @Test
    void failureRacingWaiterRegistrationDoesNotLeaveTheSourceSuspended() throws Exception {
        for (boolean beforeOffer : Arrays.asList(true, false)) {
            Fixture fixture = new Fixture(1, 1);
            fixture.assignment = Mockito.spy(fixture.assignment);
            fixture.assignment.addToQueue(Collections.singletonList(split(0)));
            UserException expected = new UserException("another producer failed");
            Mockito.doAnswer(call -> {
                if (beforeOffer) {
                    fixture.assignment.setException(expected);
                }
                boolean offered = (boolean) call.callRealMethod();
                if (!beforeOffer) {
                    fixture.assignment.setException(expected);
                }
                return offered;
            }).when(fixture.assignment).offerBatch(Mockito.any(), Mockito.any(), Mockito.any());
            ManualExecutor executor = new ManualExecutor();
            RecordingSource source = new RecordingSource(1, 2);
            fixture.start(executor, source);
            executor.runUntilIdle();
            Assertions.assertSame(expected, Assertions.assertThrows(UserException.class,
                    () -> fixture.assignment.getAssignedSplits(fixture.backend)));
            Assertions.assertEquals(1, source.closeCalls.get());
            Assertions.assertEquals(1, fixture.completions.get());
        }
    }

    private static List<Long> drain(SplitSource source, int batchSize) throws Exception {
        List<Long> result = new ArrayList<>();
        while (true) {
            List<TScanRangeLocations> batch = source.getNextBatch(batchSize);
            Assertions.assertTrue(batch.size() <= batchSize);
            if (batch.isEmpty()) {
                return result;
            }
            result.addAll(identities(batch));
        }
    }

    private static List<Long> identities(List<TScanRangeLocations> ranges) {
        List<Long> result = new ArrayList<>();
        for (TScanRangeLocations range : ranges) {
            result.add(range.getLocations().get(0).getBackendId());
        }
        return result;
    }

    private static Split split(long identity) {
        return new FileSplit(LocationPath.of("s3://bucket/file.parquet"), identity, 1, 100, 0,
                null, Collections.emptyList());
    }

    private static class RecordingSource implements SplitProducer.BatchSource {
        private final List<Split> splits = new ArrayList<>();
        private final int batchSize;
        private int next;
        final AtomicInteger closeCalls = new AtomicInteger();
        final CountDownLatch closed = new CountDownLatch(1);

        RecordingSource(int batchSize, long... identities) {
            this.batchSize = batchSize;
            for (long identity : identities) {
                splits.add(split(identity));
            }
        }

        @Override
        public List<Split> getNextBatch() throws IOException {
            int end = Math.min(splits.size(), next + batchSize);
            List<Split> batch = splits.subList(next, end);
            next = end;
            return batch;
        }

        @Override
        public void close() {
            closeCalls.incrementAndGet();
            closed.countDown();
        }
    }

    private static class ManualExecutor implements Executor {
        final Queue<Runnable> tasks = new ArrayDeque<>();
        boolean reject;

        @Override
        public void execute(Runnable task) {
            if (reject) {
                throw new RejectedExecutionException("executor stopped");
            }
            tasks.add(task);
        }

        void runNext() {
            Assertions.assertFalse(tasks.isEmpty());
            tasks.remove().run();
        }

        void runUntilIdle() {
            for (int i = 0; i < 100 && !tasks.isEmpty(); i++) {
                runNext();
            }
            Assertions.assertTrue(tasks.isEmpty(), "Producer must yield on a full queue or terminate at EOF");
        }
    }

    private static class Fixture {
        final Backend backend = new Backend(0, "127.0.0.1", 9050);
        final Backend otherBackend = new Backend(1, "127.0.0.1", 9051);
        final SplitGenerator generator = Mockito.mock(SplitGenerator.class);
        final FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
        final AtomicInteger completions = new AtomicInteger();
        final CountDownLatch completed = new CountDownLatch(1);
        final Map<Long, Integer> conversions = new HashMap<>();
        SplitAssignment assignment;

        Fixture(int batchSize, int queueCapacity) throws Exception {
            Mockito.when(policy.computeScanRangeAssignment(Mockito.any())).thenAnswer(call -> {
                Multimap<Backend, Split> result = LinkedListMultimap.create();
                for (Split split : call.<List<Split>>getArgument(0)) {
                    result.put(split.getStart() % 2 == 0 ? backend : otherBackend, split);
                }
                return result;
            });
            assignment = new SplitAssignment(policy, generator, (be, properties, split, keys, admission) -> {
                conversions.merge(split.getStart(), 1, Integer::sum);
                return new TScanRangeLocations().setLocations(Collections.singletonList(
                        new TScanRangeLocation().setBackendId(split.getStart())));
            }, Collections.emptyMap(), Collections.emptyList(), true, batchSize, queueCapacity);
        }

        void start(Executor executor, RecordingSource source) {
            new SplitProducer(assignment, executor, source, failure -> {
                if (failure != null) {
                    assignment.setException(new UserException(failure.getMessage(), failure));
                }
                completions.incrementAndGet();
                assignment.finishSchedule();
                completed.countDown();
            }, Runnable::run).start();
        }

        SplitSource source() {
            return new SplitSource(backend, assignment, 1000);
        }
    }
}
