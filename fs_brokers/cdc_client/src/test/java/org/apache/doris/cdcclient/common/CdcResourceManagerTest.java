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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.doris.cdcclient.utils.ConfigUtil;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

class CdcResourceManagerTest {
    private static final long MIB = 1024L * 1024;

    @Test
    void snapshotReaderReservationUsesConfiguredQueueAndHeap() {
        Properties config = new Properties();
        assertEquals(
                96 * MIB, new CdcResourceManager(1024 * MIB, config).getBytesPerSnapshotReader());
        assertEquals(
                384 * MIB, new CdcResourceManager(4096 * MIB, config).getBytesPerSnapshotReader());
        config.setProperty(ConfigUtil.MAX_QUEUE_BYTES_SYS_PROP, "1025");
        assertEquals(1538, new CdcResourceManager(4096 * MIB, config).getBytesPerSnapshotReader());
        config.setProperty(ConfigUtil.MAX_QUEUE_BYTES_SYS_PROP, "0");
        assertEquals(
                384 * MIB, new CdcResourceManager(4096 * MIB, config).getBytesPerSnapshotReader());
    }

    @Test
    void sinkEarlyFlushMinimumIsPositiveAndConfigurable() {
        Properties config = new Properties();
        assertEquals(10 * MIB, new CdcResourceManager(1024 * MIB, config).getSinkEarlyFlushMinBytes());
        config.setProperty("cdc.sink.early.flush.min.bytes", "1048576");
        assertEquals(MIB, new CdcResourceManager(1024 * MIB, config).getSinkEarlyFlushMinBytes());
        for (String invalid : List.of("0", "-1", "invalid")) {
            config.setProperty("cdc.sink.early.flush.min.bytes", invalid);
            assertThrows(IllegalArgumentException.class, () -> new CdcResourceManager(1024 * MIB, config));
        }
    }

    @Test
    void changingEitherRatioLeavesTheOtherQuotaUnchanged() {
        Properties config = new Properties();
        long heap = 4096 * MIB;
        config.setProperty("cdc.sink.memory.ratio", "0.25");
        CdcResourceManager resources = new CdcResourceManager(heap, config);
        assertEquals(heap / 4, resources.getSinkByteLimit());
        assertEquals(heap / 3, resources.getSnapshotQuotaBytes());
        config.setProperty("cdc.snapshot.reader.memory.ratio", "0.375");
        resources = new CdcResourceManager(heap, config);
        assertEquals(heap / 4, resources.getSinkByteLimit());
        assertEquals(1536 * MIB, resources.getSnapshotQuotaBytes());
    }

    @Test
    void overflowingQueueEstimateFailsAtInitialization() {
        Properties config = new Properties();
        config.setProperty(ConfigUtil.MAX_QUEUE_BYTES_SYS_PROP, Long.toString(Long.MAX_VALUE));
        assertThrows(ArithmeticException.class, () -> new CdcResourceManager(4096 * MIB, config));
    }

    @ParameterizedTest
    @CsvSource({
        "0,0.25",
        "0.25,-0.1",
        "0.5,0.5",
        "0.5,0.6",
        "NaN,0.25",
        "0.25,Infinity",
        "bad,0.25"
    })
    void rejectsInvalidHeapRatios(String sinkRatio, String snapshotRatio) {
        Properties config = new Properties();
        config.setProperty("cdc.sink.memory.ratio", sinkRatio);
        config.setProperty("cdc.snapshot.reader.memory.ratio", snapshotRatio);
        assertThrows(
                IllegalArgumentException.class, () -> new CdcResourceManager(4096 * MIB, config));
    }

    @Test
    void fourGiBHeapSharesAllThreeSlotsAcrossSnapshots() {
        CdcResourceManager resources = new CdcResourceManager(4096 * MIB, new Properties());
        try (var first = resources.newSnapshotQuota("first");
                var next = resources.newSnapshotQuota("next")) {
            assertEquals(3, first.tryReserveSlots(16));
            assertEquals(0, next.tryReserveSlots(1));
            first.close();
            assertEquals(1, next.tryReserveSlots(1));
        }
        assertEquals(resources.getSnapshotQuotaBytes(), resources.getAvailableSnapshotBytes());
    }

    @Test
    void taskReusesItsSlotOnlyAfterTheLastBatchCloses() throws Exception {
        CdcResourceManager resources = new CdcResourceManager(1024 * MIB, new Properties());
        try (CdcResourceManager.SnapshotQuota quota = resources.newSnapshotQuota("snapshot")) {
            assertEquals(1, quota.tryReserveSlots(1));
            try (ManagedReader<Object> reader =
                            quota.createSnapshotReader(Object::new, ignored -> terminatedWorker());
                    ReaderBatch<String> batch =
                            reader.pollBatch(ignored -> List.of("row").iterator())) {
                reader.close();
                assertNull(quota.createSnapshotReader(Object::new, ignored -> terminatedWorker()));
                batch.close();
                try (ManagedReader<Object> next =
                        quota.createSnapshotReader(Object::new, ignored -> terminatedWorker())) {
                    assertNotNull(next);
                    quota.close();
                    assertEquals(
                            resources.getBytesPerSnapshotReader(),
                            resources.getReservedSnapshotBytes());
                }
            }
        }
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void rejectsReaderLargerThanCapacityBeforeCallingFactory() {
        Properties config = new Properties();
        config.setProperty(ConfigUtil.MAX_QUEUE_BYTES_SYS_PROP, Long.toString(4096 * MIB));
        CdcResourceManager resources = new CdcResourceManager(4096 * MIB, config);
        try (var quota = resources.newSnapshotQuota("snapshot")) {
            assertThrows(IllegalArgumentException.class, () -> quota.tryReserveSlots(1));
        }
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void reservesBeforeCreationAndReleasesOnFailure() {
        CdcResourceManager resources = new CdcResourceManager(4096 * MIB, new Properties());
        IllegalStateException failure = new IllegalStateException("creation failed");
        try (var quota = resources.newSnapshotQuota("snapshot")) {
            assertEquals(1, quota.tryReserveSlots(1));
            assertSame(
                    failure,
                    assertThrows(
                            IllegalStateException.class,
                            () ->
                                    quota.createSnapshotReader(
                                            () -> {
                                                assertEquals(
                                                        resources.getBytesPerSnapshotReader(),
                                                        resources.getReservedSnapshotBytes());
                                                throw failure;
                                            },
                                            ignored -> terminatedWorker())));
            try (var reader =
                    quota.createSnapshotReader(Object::new, ignored -> terminatedWorker())) {
                assertNotNull(reader);
            }
        }
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void closingKeepsReservationUntilCloseReturnsAndReleasesOnlyOnce() throws Exception {
        CdcResourceManager resources = new CdcResourceManager(4096 * MIB, new Properties());
        CountDownLatch closing = new CountDownLatch(1);
        CountDownLatch finishClose = new CountDownLatch(1);
        AtomicInteger closes = new AtomicInteger();
        ManagedReader<Object> reader =
                managedReader(
                        resources,
                        Object::new,
                        ignored -> {
                            closes.incrementAndGet();
                            closing.countDown();
                            try {
                                assertTrue(finishClose.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                            }
                            return terminatedWorker();
                        });
        FutureTask<Void> first =
                new FutureTask<>(
                        () -> {
                            reader.close();
                            return null;
                        });
        FutureTask<Void> second =
                new FutureTask<>(
                        () -> {
                            reader.close();
                            return null;
                        });
        new Thread(first).start();
        try {
            assertTrue(closing.await(5, TimeUnit.SECONDS));
            new Thread(second).start();
            assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
            // Closing a different reader must not need the slow connector's lock.
            managedReader(resources, Object::new, ignored -> terminatedWorker()).close();
        } finally {
            finishClose.countDown();
        }
        first.get(5, TimeUnit.SECONDS);
        second.get(5, TimeUnit.SECONDS);
        assertEquals(1, closes.get());
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void failedCloseRetainsReservationForRetry() {
        CdcResourceManager resources = new CdcResourceManager(4096 * MIB, new Properties());
        AtomicInteger attempts = new AtomicInteger();
        ManagedReader<Object> reader =
                managedReader(
                        resources,
                        Object::new,
                        ignored -> {
                            if (attempts.getAndIncrement() == 0) {
                                throw new IllegalStateException("close failed");
                            }
                            return terminatedWorker();
                        });
        assertThrows(IllegalStateException.class, reader::close);
        assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
        resources.retryClosingReaders();
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void onlyOneConcurrentReaderCanAcquireTheLastReservation() throws Exception {
        CdcResourceManager resources = new CdcResourceManager(288 * MIB, new Properties());
        ExecutorService callers = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger creations = new AtomicInteger();
        Callable<ManagedReader<Integer>> create =
                () -> {
                    ready.countDown();
                    assertTrue(start.await(5, TimeUnit.SECONDS));
                    return managedReader(
                            resources, creations::incrementAndGet, ignored -> terminatedWorker());
                };
        try {
            Future<ManagedReader<Integer>> first = callers.submit(create);
            Future<ManagedReader<Integer>> second = callers.submit(create);
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
            } finally {
                start.countDown();
            }
            try (ManagedReader<Integer> one = first.get(5, TimeUnit.SECONDS);
                    ManagedReader<Integer> two = second.get(5, TimeUnit.SECONDS)) {
                assertTrue((one == null) != (two == null));
                assertEquals(1, creations.get());
                assertEquals(
                        resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
            }
        } finally {
            start.countDown();
            callers.shutdownNow();
        }
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @Test
    void polledBatchRetainsReservationAfterReaderCloseUntilBatchClose() throws Exception {
        CdcResourceManager resources = new CdcResourceManager(4096 * MIB, new Properties());
        try (ManagedReader<Object> reader =
                        managedReader(resources, Object::new, ignored -> terminatedWorker());
                ReaderBatch<String> batch =
                        reader.pollBatch(
                                ignored -> Collections.singletonList("record").iterator())) {
            reader.close();
            resources.refreshClosingReaders();
            assertNull(reader.getReader());
            assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
            assertEquals("record", batch.next());
            assertFalse(batch.hasNext());
            assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
            batch.close();
            batch.close();
            resources.refreshClosingReaders();
            assertEquals(0, resources.getReservedSnapshotBytes());
        }
    }

    @Test
    void retainsReservationAcrossCloseTimeoutUntilWorkerAndPollExit() throws Exception {
        CdcResourceManager resources = new CdcResourceManager(4096 * MIB, new Properties());
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch finishWorker = new CountDownLatch(1);
        worker.submit(
                () -> {
                    finishWorker.await();
                    return null;
                });
        AtomicInteger closes = new AtomicInteger();
        ManagedReader<Object> reader =
                managedReader(
                        resources,
                        Object::new,
                        ignored -> {
                            closes.incrementAndGet();
                            worker.shutdown();
                            return worker;
                        });
        CountDownLatch polling = new CountDownLatch(1);
        CountDownLatch finishPoll = new CountDownLatch(1);
        FutureTask<Void> poll =
                new FutureTask<>(
                        () -> {
                            try (ReaderBatch<Object> ignored =
                                    reader.pollBatch(
                                            unused -> {
                                                polling.countDown();
                                                // The connector needs time to exit even after
                                                // interruption.
                                                Uninterruptibles.awaitUninterruptibly(finishPoll);
                                                return Collections.emptyIterator();
                                            })) {
                                return null;
                            }
                        });
        new Thread(poll).start();
        try {
            assertTrue(polling.await(5, TimeUnit.SECONDS));
            reader.close();
            resources.retryClosingReaders();
            assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
            try (ReaderBatch<Object> batch =
                    reader.pollBatch(
                            ignored -> {
                                throw new AssertionError("poll after close");
                            })) {
                assertFalse(batch.hasNext());
            }
            finishWorker.countDown();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
            resources.retryClosingReaders();
            assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
            finishPoll.countDown();
            poll.get(5, TimeUnit.SECONDS);
            assertEquals(0, resources.getReservedSnapshotBytes());
            resources.retryClosingReaders();
            assertEquals(1, closes.get());
        } finally {
            finishWorker.countDown();
            finishPoll.countDown();
            worker.shutdownNow();
        }
    }

    private static ExecutorService terminatedWorker() {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        worker.shutdown();
        return worker;
    }

    private static <T> ManagedReader<T> managedReader(
            CdcResourceManager resources,
            Supplier<T> factory,
            Function<T, ExecutorService> closer) {
        try (var quota = resources.newSnapshotQuota("snapshot")) {
            return quota.tryReserveSlots(1) == 0
                    ? null
                    : quota.createSnapshotReader(factory, closer);
        }
    }
}
