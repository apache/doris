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

package org.apache.doris.connector.fluss;

import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.ListOffsetsResult;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

class FlussOffsetRetryTest {
    private static final TablePath TABLE = TablePath.of("db", "events");

    @Test
    void retryBothMissingRouteAndAsyncLeadershipChange() {
        AtomicInteger calls = new AtomicInteger();
        FlussAdminOps ops = offsets(() -> {
            int attempt = calls.incrementAndGet();
            if (attempt == 1) {
                throw new LeaderNotAvailableException("old server removed");
            }
            if (attempt == 2) {
                return new ListOffsetsResult(Map.of(0, CompletableFuture.completedFuture(3L),
                        1, CompletableFuture.failedFuture(new NotLeaderOrFollowerException("moved"))));
            }
            return new ListOffsetsResult(Map.of(0, CompletableFuture.completedFuture(5L),
                    1, CompletableFuture.completedFuture(8L)));
        });
        Assertions.assertEquals(Map.of(0, 5L, 1, 8L),
                ops.listOffsets(TABLE, 1L, null, List.of(0, 1), new OffsetSpec.LatestSpec()));
        Assertions.assertEquals(3, calls.get());
    }

    @Test
    void retryWhenTheOldTabletDisconnectsBeforePublishingTheNewLeader() {
        AtomicInteger calls = new AtomicInteger();
        FlussAdminOps ops = offsets(() -> {
            if (calls.incrementAndGet() == 1) {
                return new ListOffsetsResult(Map.of(0, CompletableFuture.failedFuture(
                        new NetworkException("Disconnected from node"))));
            }
            return new ListOffsetsResult(Map.of(0, CompletableFuture.completedFuture(2L)));
        });
        Assertions.assertEquals(Map.of(0, 2L),
                ops.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.LatestSpec()));
        Assertions.assertEquals(2, calls.get());
    }

    @Test
    void retryWhenTheSynchronousMetadataJoinLosesTheOldTablet() {
        AtomicInteger calls = new AtomicInteger();
        FlussAdminOps ops = offsets(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new CompletionException(new NetworkException("Disconnected from node"));
            }
            return new ListOffsetsResult(Map.of(0, CompletableFuture.completedFuture(2L)));
        });
        Assertions.assertEquals(Map.of(0, 2L),
                ops.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.LatestSpec()));
        Assertions.assertEquals(2, calls.get());
    }

    @Test
    void propagateUnrelatedMetadataJoinFailuresWithoutRetrying() {
        AtomicInteger calls = new AtomicInteger();
        CompletionException failure = new CompletionException(new FlussRuntimeException("invalid metadata"));
        FlussAdminOps ops = offsets(() -> {
            calls.incrementAndGet();
            throw failure;
        });
        Assertions.assertSame(failure, Assertions.assertThrows(CompletionException.class,
                () -> ops.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.LatestSpec())));
        Assertions.assertEquals(1, calls.get());
    }

    @Test
    void retryOnlyTheUnassignedLeaderErrorFromMetadataUpdater() {
        AtomicInteger calls = new AtomicInteger();
        FlussAdminOps ops = offsets(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new FlussRuntimeException("Leader not found after retry  3 times for table bucket: "
                        + "TableBucket{tableId=1, bucket=0}");
            }
            return new ListOffsetsResult(Map.of(0, CompletableFuture.completedFuture(7L)));
        });
        Assertions.assertEquals(Map.of(0, 7L),
                ops.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.LatestSpec()));
        Assertions.assertEquals(2, calls.get());
        FlussRuntimeException other = new FlussRuntimeException("metadata fetch failed");
        FlussAdminOps invalid = offsets(() -> {
            calls.incrementAndGet();
            throw other;
        });
        Assertions.assertSame(other, Assertions.assertThrows(FlussRuntimeException.class,
                () -> invalid.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.LatestSpec())));
        Assertions.assertEquals(3, calls.get());
    }

    @Test
    void permanentFailureIsBoundedAndOtherErrorsAreNotRetried() {
        AtomicInteger calls = new AtomicInteger();
        LeaderNotAvailableException failure = new LeaderNotAvailableException("offline");
        FlussAdminOps ops = offsets(() -> {
            calls.incrementAndGet();
            throw failure;
        });
        Assertions.assertSame(failure, Assertions.assertThrows(LeaderNotAvailableException.class,
                () -> ops.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.EarliestSpec())));
        Assertions.assertEquals(5, calls.get());
        FlussAdminOps invalid = offsets(() -> {
            calls.incrementAndGet();
            throw new IllegalArgumentException("invalid bucket");
        });
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> invalid.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.LatestSpec()));
        Assertions.assertEquals(6, calls.get());
    }

    @Test
    void rejectOffsetsFromARecreatedTableEvenIfTheReplacementIsEmpty() {
        AtomicInteger calls = new AtomicInteger();
        FlussAdminOps ops = offsets(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new LeaderNotAvailableException("moved");
            }
            return new ListOffsetsResult(Map.of(0, CompletableFuture.completedFuture(0L)));
        });
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.listOffsets(TABLE, 42L, null, List.of(0), new OffsetSpec.LatestSpec()));
        Assertions.assertTrue(error.getMessage().contains("table db.events"));
        Assertions.assertEquals(2, calls.get());
    }

    @Test
    void neverRetryAnOffsetRequestWhosePartitionIdentityCannotBePinned() {
        LeaderNotAvailableException moved = new LeaderNotAvailableException("moved");
        AtomicInteger calls = new AtomicInteger();
        FlussAdminOps ops = offsets(() -> {
            if (calls.incrementAndGet() == 1) {
                throw moved;
            }
            return new ListOffsetsResult(Map.of(0, CompletableFuture.completedFuture(0L)));
        });
        Assertions.assertSame(moved, Assertions.assertThrows(LeaderNotAvailableException.class,
                () -> ops.listOffsets(TABLE, 1L, "p", List.of(0), new OffsetSpec.LatestSpec())));
        Assertions.assertEquals(1, calls.get());
    }

    @Test
    void interruptStopsTheRetryAndPreservesTheFlag() {
        FlussAdminOps ops = offsets(() -> {
            Thread.currentThread().interrupt();
            throw new LeaderNotAvailableException("offline");
        });
        try {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> ops.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.LatestSpec()));
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void closingDuringAnRpcDefersCleanupAndRejectsMoreWork() throws Exception {
        AtomicInteger adminCloses = new AtomicInteger();
        AtomicInteger transportCloses = new AtomicInteger();
        CompletableFuture<Void> disconnect = new CompletableFuture<>();
        ClassLoader loader = getClass().getClassLoader();
        Admin admin = (Admin) Proxy.newProxyInstance(loader, new Class<?>[] {Admin.class}, (proxy, method, args) -> {
            // Model cleanup that consumes the borrower's interrupt.
            Thread.interrupted();
            adminCloses.incrementAndGet();
            return null;
        });
        Connection connection = (Connection) Proxy.newProxyInstance(loader, new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getAdmin")) {
                        return admin;
                    }
                    transportCloses.incrementAndGet();
                    disconnect.complete(null);
                    return null;
                });
        FlussAdminSession session = new FlussAdminSession(() -> connection);
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Long> response = new CompletableFuture<>();
        Future<Boolean> pending = session.retry(() -> {
            session.call(client -> {
                entered.countDown();
                disconnect.join();
                response.join();
                Thread.currentThread().interrupt();
                return null;
            });
            return Thread.currentThread().isInterrupted();
        });
        try {
            Assertions.assertTrue(entered.await(10, TimeUnit.SECONDS));
            session.close();
            Assertions.assertEquals(1, transportCloses.get());
            Assertions.assertTrue(disconnect.isDone());
            Assertions.assertEquals(0, adminCloses.get());
            Assertions.assertThrows(DorisConnectorException.class, () -> session.call(client -> 0));
        } finally {
            disconnect.complete(null);
            response.complete(7L);
            session.close();
        }
        Assertions.assertTrue(pending.get(10, TimeUnit.SECONDS));
        Assertions.assertEquals(1, adminCloses.get());
        Assertions.assertEquals(1, transportCloses.get());
    }

    @Test
    void interruptWhileRetryIsStartingCancelsTheWorker() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch entering = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        FlussAdminOps ops = offsets(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new LeaderNotAvailableException("moved");
            }
            entering.countDown();
            try {
                release.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                interrupted.countDown();
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("stopped");
        });
        FutureTask<Boolean> planning = new FutureTask<>(() -> {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> ops.listOffsets(TABLE, 1L, null, List.of(0), new OffsetSpec.LatestSpec()));
            return Thread.currentThread().isInterrupted();
        });
        Thread thread = new Thread(planning);
        thread.start();
        try {
            Assertions.assertTrue(entering.await(10, TimeUnit.SECONDS));
            thread.interrupt();
            Assertions.assertTrue(planning.get(10, TimeUnit.SECONDS));
            Assertions.assertTrue(interrupted.await(10, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            thread.interrupt();
            thread.join(10000);
        }
    }

    private static FlussAdminOps offsets(Supplier<ListOffsetsResult> request) {
        ClassLoader loader = FlussOffsetRetryTest.class.getClassLoader();
        Admin admin = (Admin) Proxy.newProxyInstance(loader, new Class<?>[] {Admin.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getTableInfo")) {
                        return CompletableFuture.completedFuture(FlussTestTables.builder(TABLE)
                                .column("id", DataTypes.INT()).build());
                    }
                    return request.get();
                });
        Connection connection = (Connection) Proxy.newProxyInstance(loader, new Class<?>[] {Connection.class},
                (proxy, method, args) -> admin);
        return new ConnectionBackedFlussAdminOps(connection, "catalog", "localhost");
    }
}
