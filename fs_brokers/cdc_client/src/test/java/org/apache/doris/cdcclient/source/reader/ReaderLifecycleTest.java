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

package org.apache.doris.cdcclient.source.reader;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;

import org.apache.doris.cdcclient.common.CdcResourceManager;
import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.source.reader.mysql.MySqlSourceReader;
import org.apache.doris.cdcclient.source.reader.postgres.PostgresSourceReader;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.FetchRecordRequest;
import org.apache.doris.job.cdc.request.JobBaseConfig;
import org.apache.doris.job.cdc.request.JobBaseRecordRequest;
import org.apache.doris.job.cdc.request.WriteRecordRequest;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceRecords;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitBase;
import org.apache.flink.cdc.connectors.base.source.meta.wartermark.WatermarkEvent;
import org.apache.flink.cdc.connectors.base.source.meta.wartermark.WatermarkKind;
import org.apache.flink.cdc.connectors.postgres.source.offset.PostgresOffset;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.flink.cdc.connectors.base.source.reader.external.FetchTask;
import org.apache.flink.cdc.connectors.base.source.reader.external.Fetcher;
import org.apache.flink.cdc.connectors.base.source.reader.external.IncrementalSourceScanFetcher;
import org.apache.flink.cdc.connectors.mysql.debezium.reader.BinlogSplitReader;
import org.apache.flink.cdc.connectors.mysql.debezium.reader.SnapshotSplitReader;
import org.apache.flink.cdc.connectors.mysql.debezium.task.context.StatefulTaskContext;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Isolated
class ReaderLifecycleTest {
    private final CdcResourceManager resources = Env.getCurrentEnv().getCdcResourceManager();

    private static CdcResourceManager twoSlotManager() throws Exception {
        var constructor = CdcResourceManager.class.getDeclaredConstructor(long.class, Properties.class);
        constructor.setAccessible(true);
        Properties properties = new Properties();
        properties.setProperty("cdc.snapshot.reader.memory.ratio", "0.375");
        return constructor.newInstance(512L * 1024 * 1024, properties);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void firstSnapshotThreadStartFailureReleasesReaderAndQuota(boolean mysql) {
        Fixture fixture = new Fixture(mysql);
        fixture.failThreadStart = true;
        WriteRecordRequest req = request(mysql, 100);
        try {
            var failure = assertThrows(InvocationTargetException.class,
                    () -> prepareSnapshots(fixture.source, mysql, req, 1));
            assertSame(fixture.startFailure, failure.getCause());
            assertEquals(1, fixture.closed.get());
            assertEquals(0, resources.getReservedSnapshotBytes());
        } finally {
            fixture.source.release(req);
        }
    }

    @Test
    void canConfirmTerminationOfPostgresSnapshotExecutor() {
        JdbcIncrementalSourceReader source = new PostgresSourceReader();
        JobBaseConfig config = request(false, 100);
        assertTrue(
                JdbcIncrementalSourceReader.closeSnapshotFetcher(
                                source.getSnapshotSplitReader(config, 0), false)
                        .isTerminated());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void incrementalCanStartReuseAndRebuildWithNoSnapshotSlots(boolean mysql) throws Exception {
        Fixture fixture = new Fixture(mysql);
        WriteRecordRequest request = request(mysql, 100);
        try (CdcResourceManager.SnapshotQuota occupied = resources.newSnapshotQuota("holder")) {
            assertTrue(occupied.tryAcquireReaderSlots(Integer.MAX_VALUE) > 0);
            long reserved = resources.getReservedSnapshotBytes();
            fixture.source.prepareAndSubmitSplit(request);
            fixture.source.prepareAndSubmitSplit(request);
            assertEquals(1, fixture.created.get());
            assertEquals(reserved, resources.getReservedSnapshotBytes());
            fixture.source.prepareAndSubmitSplit(request(mysql, 200));
            assertEquals(2, fixture.created.get());
            assertEquals(1, fixture.closed.get());
            assertEquals(reserved, resources.getReservedSnapshotBytes());
        } finally {
            fixture.source.release(request);
            fixture.source.release(request);
        }
        assertEquals(2, fixture.closed.get());
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void failedSubmissionClosesReaderEvenWhenReuseWasRequested(boolean mysql) {
        Fixture fixture = new Fixture(mysql);
        fixture.failSubmit = true;
        WriteRecordRequest request = request(mysql, 100);
        request.setReuseReader(true);
        try {
            assertThrows(Exception.class, () -> fixture.source.prepareAndSubmitSplit(request));
            assertEquals(1, fixture.closed.get());
            assertEquals(0, resources.getReservedSnapshotBytes());
        } finally {
            fixture.source.release(request);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void partialSnapshotCreationRetainsQuotaUntilStartedSubmitReturns(boolean mysql)
            throws Exception {
        CdcResourceManager resources = twoSlotManager();
        Fixture fixture = new Fixture(mysql, resources);
        fixture.failSecondCreation = true;
        fixture.submitStarted = new CountDownLatch(1);
        fixture.finishSubmit = new CountDownLatch(1);
        WriteRecordRequest request = request(mysql, 100);
        FutureTask<Void> task =
                new FutureTask<>(
                        () -> {
                            InvocationTargetException failure =
                                    assertThrows(
                                            InvocationTargetException.class,
                                            () -> prepareSnapshots(fixture.source, mysql, request, 2));
                            assertTrue(failure.getCause() instanceof IllegalStateException);
                            return null;
                        });
        new Thread(task).start();
        try {
            assertTrue(fixture.submitStarted.await(5, TimeUnit.SECONDS));
            task.get(5, TimeUnit.SECONDS);
            if (!mysql) {
                assertTrue(fixture.submitInterrupted.await(5, TimeUnit.SECONDS));
                assertTrue(fixture.scanExecutor.isShutdown());
            }
            assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
            assertEquals(0, fixture.closed.get());
        } finally {
            fixture.finishSubmit.countDown();
            fixture.source.release(request);
        }
        await().atMost(Duration.ofSeconds(5)).until(() -> resources.getReservedSnapshotBytes() == 0);
        assertEquals(1, fixture.closed.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void cancellingBlockedSnapshotPollReleasesQuota(boolean mysql) throws Exception {
        Fixture fixture = new Fixture(mysql);
        fixture.pollStarted = new CountDownLatch(1);
        WriteRecordRequest request = request(mysql, 100);
        try {
            prepareSnapshots(fixture.source, mysql, request, 1);
            assertTrue(fixture.source.isPreparingSnapshot());
            pollWatermarks(fixture);
            assertFalse(fixture.source.isPreparingSnapshot());
            assertTrue(fixture.pollStarted.await(5, TimeUnit.SECONDS));
            fixture.source.release(request);
            assertTrue(fixture.pollInterrupted.await(2, TimeUnit.SECONDS));
            await().atMost(Duration.ofSeconds(5))
                    .until(
                            () -> {
                                resources.releaseTerminatedReaders();
                                return resources.getReservedSnapshotBytes() == 0;
                            });
            assertEquals(1, fixture.closed.get());
        } finally {
            fixture.unblockPoll.countDown();
            fixture.source.release(request);
        }
    }

    @Test
    void mysqlCloseFailureDoesNotStrandSnapshotQuota() throws Exception {
        Fixture fixture = new Fixture(true);
        fixture.skipWorkerShutdown = true;
        var source = (MySqlSourceReader) fixture.source;
        var request = request(true, 100);
        prepareSnapshots(source, true, request, 1);
        var context = source.getSnapshotReaderContexts().get(0);
        context.getSubmitFuture().get(5, TimeUnit.SECONDS);
        var worker = context.getManagedReader().getReader().getExecutorService();
        try {
            assertFalse(worker.isShutdown());
            source.release(request);
            assertTrue(worker.isShutdown());
            await().atMost(Duration.ofSeconds(5)).until(() -> {
                resources.releaseTerminatedReaders();
                return resources.getReservedSnapshotBytes() == 0;
            });
            assertTrue(worker.isTerminated());
        } finally {
            worker.shutdownNow();
            source.release(request);
            resources.releaseTerminatedReaders();
        }
    }

    @Test
    void cancellingPostgresSnapshotUnblocksProducerOnFullQueue() throws Exception {
        var source = (PostgresSourceReader) new Fixture(false).source;
        var request = request(false, 100);
        var queue = new ChangeEventQueue.Builder<String>()
                .pollInterval(Duration.ofMillis(50)).maxQueueSize(1).maxBatchSize(1).build();
        queue.enqueue("first");
        prepareSnapshots(source, false, request, 1);
        var context = source.getSnapshotReaderContexts().get(0);
        context.getSubmitFuture().get(5, TimeUnit.SECONDS);
        var worker = context.getManagedReader().getReader().getExecutorService();
        CountDownLatch writing = new CountDownLatch(1);
        var producer = worker.submit(() -> {
            writing.countDown();
            queue.enqueue("second");
            return null;
        });
        try {
            assertTrue(writing.await(5, TimeUnit.SECONDS));
            assertFalse(producer.isDone());
            var close = new FutureTask<Void>(() -> source.release(request), null);
            new Thread(close).start();
            close.get(5, TimeUnit.SECONDS);
            assertTrue(worker.isTerminated());
            assertEquals(0, resources.getReservedSnapshotBytes());
        } finally {
            worker.shutdownNow();
            source.release(request);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void releasingReaderInterruptsSnapshotAdmissionWithoutWaitingForCapacity(boolean mysql)
            throws Exception {
        Env env = Env.getCurrentEnv();
        WriteRecordRequest request = request(mysql, 100);
        SourceReader source = env.getReaderAndClaim(request, request.getTaskId(), () -> false);
        try (var holder = resources.newSnapshotQuota("holder")) {
            assertTrue(holder.tryAcquireReaderSlots(Integer.MAX_VALUE) > 0);
            long reserved = resources.getReservedSnapshotBytes();
            FutureTask<Void> prepare = new FutureTask<>(() -> {
                var error = assertThrows(InvocationTargetException.class,
                        () -> prepareSnapshots(source, mysql, request, 16, request.getTaskId()));
                assertTrue(error.getCause() instanceof CancellationException);
                return null;
            });
            Thread worker = new Thread(prepare);
            worker.start();
            try {
                await().atMost(Duration.ofSeconds(5))
                        .until(() -> resources.isWaitingForSnapshot(request.getTaskId()));
                CompletableFuture.runAsync(() -> source.release(request)).get(5, TimeUnit.SECONDS);
                prepare.get(5, TimeUnit.SECONDS);
                assertFalse(resources.isWaitingForSnapshot(request.getTaskId()));
                assertEquals(reserved, resources.getReservedSnapshotBytes());
            } finally {
                worker.interrupt();
            }
        } finally {
            source.release(request);
            env.close(request.getJobId());
        }
        assertEquals(0, resources.getReservedSnapshotBytes());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void displacedTaskCannotReplaceTheNewOwnersSnapshot(boolean mysql) {
        Env env = Env.getCurrentEnv();
        WriteRecordRequest request = request(mysql, 100);
        SourceReader source = env.getReaderAndClaim(request, request.getTaskId(), () -> false);
        try {
            var next = (AbstractCdcSourceReader) env.getReaderAndClaim(request, "next", () -> false);
            var quota = next.newSnapshotQuota(request.getJobId());
            var failure = assertThrows(InvocationTargetException.class,
                    () -> prepareSnapshots(source, mysql, request, 1, request.getTaskId()));
            assertTrue(failure.getCause() instanceof CancellationException);
            assertSame(quota, next.getSnapshotQuota());
            assertEquals(0, resources.getReservedSnapshotBytes());
        } finally {
            source.release(request);
            env.close(request.getJobId());
        }
    }

    @Test
    void unclaimedSnapshotFailsFastWithoutOpeningAReader() {
        Fixture fixture = new Fixture(true);
        // Internal requests can supply splits directly. Standalone SQL only generates binlog metadata.
        FetchRecordRequest request = new FetchRecordRequest();
        request.setJobId("debug-snapshot");
        request.setTaskId("debug-request");
        try (CdcResourceManager.SnapshotQuota occupied = resources.newSnapshotQuota("holder")) {
            assertTrue(occupied.tryAcquireReaderSlots(Integer.MAX_VALUE) > 0);
            InvocationTargetException rejected =
                    assertThrows(
                            InvocationTargetException.class,
                            () -> prepareSnapshots(fixture.source, true, request, 2));
            assertTrue(rejected.getCause() instanceof IllegalStateException);
            assertTrue(
                    rejected.getCause().getMessage().contains("snapshot reader memory quota unavailable"));
            assertEquals(0, fixture.created.get());
        } finally {
            fixture.source.release(request);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void finishedSplitLetsNextSplitStartWhileSiblingIsStillReading(boolean mysql) throws Exception {
        CdcResourceManager resources = twoSlotManager();
        Fixture fixture = new Fixture(mysql, resources);
        fixture.emitWatermarks = true;
        WriteRecordRequest request = request(mysql, 100);
        try {
            SplitReadResult result = prepareSnapshots(fixture.source, mysql, request, 5);
            assertEquals(5, result.getSplits().size());
            assertEquals(2, fixture.created.get());
            await().atMost(Duration.ofSeconds(5)).until(() -> {
                pollWatermarks(fixture);
                return fixture.created.get() == 5;
            });
            assertTrue(fixture.closed.get() >= 3);
            assertFalse(fixture.source.isSnapshotFinished());
            fixture.finishFirstSplit.set(true);
            await().atMost(Duration.ofSeconds(5)).until(() -> {
                pollWatermarks(fixture);
                return fixture.source.isSnapshotFinished();
            });
            assertEquals(5, fixture.closed.get());
            assertEquals(0, resources.getReservedSnapshotBytes());
        } finally {
            fixture.source.release(request);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void singleSlotDrainsPendingSplitsInOrder(boolean mysql) throws Exception {
        CdcResourceManager resources = twoSlotManager();
        Fixture fixture = new Fixture(mysql, resources);
        fixture.emitWatermarks = true;
        fixture.finishFirstSplit.set(true);
        WriteRecordRequest request = request(mysql, 100);
        try (var holder = resources.newSnapshotQuota("holder")) {
            assertEquals(1, holder.tryAcquireReaderSlots(1));
            prepareSnapshots(fixture.source, mysql, request, 3);
            assertEquals(1, fixture.created.get());
            await().atMost(Duration.ofSeconds(5)).until(() -> {
                pollWatermarks(fixture);
                assertTrue(fixture.created.get() - fixture.closed.get() <= 1);
                return fixture.source.isSnapshotFinished();
            });
            assertEquals(3, fixture.closed.get());
            assertEquals(resources.getBytesPerSnapshotReader(), resources.getReservedSnapshotBytes());
        } finally {
            fixture.source.release(request);
        }
    }

    private static void pollWatermarks(Fixture fixture) throws Exception {
        assertFalse(fixture.source.pollRecords().hasNext(), "Watermarks are consumed by the reader");
    }

    private static SplitReadResult prepareSnapshots(
            SourceReader source, boolean mysql, JobBaseRecordRequest request, int count)
            throws Exception {
        return prepareSnapshots(source, mysql, request, count, null);
    }

    private static SplitReadResult prepareSnapshots(
            SourceReader source, boolean mysql, JobBaseRecordRequest request, int count, String ownerTaskId)
            throws Exception {
        TableId table = TableId.parse("test.orders");
        List<Object> splits = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String splitId = "orders:" + i;
            splits.add(
                    mysql
                            ? new MySqlSnapshotSplit(
                                    table,
                                    splitId,
                                    new RowType(List.of()),
                                    null,
                                    null,
                                    null,
                                    Map.of())
                            : new org.apache.flink.cdc.connectors.base.source.meta.split
                                    .SnapshotSplit(
                                    table,
                                    splitId,
                                    new RowType(List.of()),
                                    null,
                                    null,
                                    null,
                                    Map.of()));
        }
        Method prepare =
                (mysql ? MySqlSourceReader.class : JdbcIncrementalSourceReader.class)
                        .getDeclaredMethod(
                                "prepareSnapshotSplits", List.class, JobBaseRecordRequest.class, String.class);
        prepare.setAccessible(true);
        return (SplitReadResult) prepare.invoke(source, splits, request, ownerTaskId);
    }

    private static WriteRecordRequest request(boolean mysql, long offset) {
        WriteRecordRequest request = new WriteRecordRequest();
        request.setJobId("123");
        request.setTaskId("task");
        request.setDataSource(mysql ? "MYSQL" : "POSTGRES");
        request.setConfig(
                Map.of(
                        DataSourceConfigKeys.JDBC_URL,
                                mysql
                                        ? "jdbc:mysql://localhost:3306/test"
                                        : "jdbc:postgresql://localhost:5432/test",
                        DataSourceConfigKeys.USER, "user",
                        DataSourceConfigKeys.PASSWORD, "password",
                        DataSourceConfigKeys.DATABASE, "test",
                        DataSourceConfigKeys.SCHEMA, "public",
                        DataSourceConfigKeys.INCLUDE_TABLES, "orders",
                        DataSourceConfigKeys.OFFSET, DataSourceConfigKeys.OFFSET_INITIAL));
        request.setMeta(
                Map.of(
                        "splitId",
                        "binlog-split",
                        "startingOffset",
                        mysql
                                ? Map.of("file", "binlog.000001", "pos", Long.toString(offset))
                                : Map.of("lsn", Long.toString(offset))));
        return request;
    }

    private static class Fixture {
        final AtomicInteger created = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();
        final AbstractCdcSourceReader source;
        final AtomicBoolean finishFirstSplit = new AtomicBoolean();
        boolean emitWatermarks;
        boolean failSubmit;
        boolean failSecondCreation;
        boolean failThreadStart;
        final Error startFailure = new OutOfMemoryError("unable to create native thread");
        boolean skipWorkerShutdown;
        CountDownLatch pollStarted;
        final CountDownLatch unblockPoll = new CountDownLatch(1);
        final CountDownLatch pollInterrupted = new CountDownLatch(1);
        CountDownLatch submitStarted;
        CountDownLatch finishSubmit;

        final CountDownLatch submitInterrupted = new CountDownLatch(1);
        java.util.concurrent.ExecutorService scanExecutor;

        Fixture(boolean mysql) {
            this(mysql, null);
        }

        Fixture(boolean mysql, CdcResourceManager manager) {
            source =
                    mysql
                            ? new MySqlSourceReader() {
                                @Override
                                protected CdcResourceManager.SnapshotQuota newSnapshotQuota(String jobId) {
                                    if (manager == null) {
                                        return super.newSnapshotQuota(jobId);
                                    }
                                    snapshotQuota = manager.newSnapshotQuota(jobId);
                                    return snapshotQuota;
                                }

                                @Override
                                protected SnapshotSplitReader getSnapshotSplitReader(
                                        JobBaseConfig request, int index) {
                                    return fakeReader(true, true);
                                }

                                @Override
                                protected BinlogSplitReader getBinlogSplitReader(
                                        JobBaseConfig request) {
                                    return fakeReader(true, false);
                                }
                            }
                            : new PostgresSourceReader() {
                                @Override
                                protected CdcResourceManager.SnapshotQuota newSnapshotQuota(String jobId) {
                                    if (manager == null) {
                                        return super.newSnapshotQuota(jobId);
                                    }
                                    snapshotQuota = manager.newSnapshotQuota(jobId);
                                    return snapshotQuota;
                                }

                                @Override
                                protected IncrementalSourceScanFetcher getSnapshotSplitReader(
                                        JobBaseConfig request, int index) {
                                    return fakeReader(false, true);
                                }

                                @Override
                                protected Fetcher<SourceRecords, SourceSplitBase>
                                        getBinlogSplitReader(JobBaseConfig request) {
                                    return fakeReader(false, false);
                                }

                                @Override
                                protected void validateStreamSource(
                                        Offset offset, JobBaseRecordRequest request) {}

                                @Override
                                protected FetchTask<SourceSplitBase> createFetchTaskFromSplit(
                                        JobBaseConfig request, SourceSplitBase split) {
                                    return new FetchTask<>() {
                                        public void execute(Context context) {}

                                        public boolean isRunning() {
                                            return false;
                                        }

                                        public SourceSplitBase getSplit() {
                                            return split;
                                        }

                                        public void close() {}
                                    };
                                }
                            };
            TableId tableId =
                    mysql ? TableId.parse("test.orders") : TableId.parse("public.orders", false);
            Table table = Table.editor().tableId(tableId).create();
            TableChanges.TableChange schema =
                    new TableChanges.TableChange(TableChanges.TableChangeType.CREATE, table);
            source.setTableSchemas(new HashMap<>(Map.of(tableId, schema)));
        }

        @SuppressWarnings("unchecked")
        private <R> R fakeReader(boolean mysql, boolean snapshot) {
            if (failThreadStart) {
                ((ThreadPoolExecutor) source.getSnapshotPollExecutor()).setThreadFactory(r -> {
                    throw startFailure;
                });
            }
            int index = created.getAndIncrement();
            if (index == 1 && failSecondCreation) {
                try {
                    assertTrue(submitStarted.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                throw new IllegalStateException("second creation failed");
            }
            if (!mysql && snapshot) {
                return (R)
                        new IncrementalSourceScanFetcher(null, 0) {
                            @Override
                            public void submitTask(FetchTask<SourceSplitBase> task) {
                                scanExecutor = getExecutorService();
                                submitted();
                            }

                            @Override
                            public Iterator<SourceRecords> pollSplitRecords() {
                                SourceRecord watermark = watermark(index);
                                return watermark == null
                                        ? null
                                        : List.of(new SourceRecords(List.of(watermark))).iterator();
                            }

                            @Override
                            public void close() {
                                super.close();
                                closed.incrementAndGet();
                            }
                        };
            }
            if (!mysql) {
                return (R)
                        new Fetcher<SourceRecords, SourceSplitBase>() {
                            public void submitTask(FetchTask<SourceSplitBase> task) {
                                submitted();
                            }

                            public Iterator<SourceRecords> pollSplitRecords() {
                                return null;
                            }

                            public boolean isFinished() {
                                return false;
                            }

                            public void close() {
                                closed.incrementAndGet();
                            }
                        };
            }
            if (snapshot) {
                return (R)
                        new SnapshotSplitReader((StatefulTaskContext) null, 0) {
                            @Override
                            public void submitSplit(MySqlSplit split) {
                                submitted();
                            }

                            @Override
                            public Iterator<
                                            org.apache.flink.cdc.connectors.mysql.source.split
                                                    .SourceRecords>
                                    pollSplitRecords() {
                                SourceRecord event = watermark(index);
                                if (event == null) {
                                    return null;
                                }
                                SourceRecord mysqlEvent =
                                        new SourceRecord(
                                                event.sourcePartition(),
                                                Map.of("file", "binlog.000001", "pos", 100),
                                                event.topic(),
                                                event.keySchema(),
                                                event.key(),
                                                event.valueSchema(),
                                                event.value());
                                return List.of(
                                                new org.apache.flink.cdc.connectors.mysql.source
                                                        .split.SourceRecords(List.of(mysqlEvent)))
                                        .iterator();
                            }

                            @Override
                            public void close() {
                                // A failed queue poll is swallowed by SnapshotSplitReader.close().
                                if (!skipWorkerShutdown) {
                                    getExecutorService().shutdownNow();
                                }
                                closed.incrementAndGet();
                            }
                        };
            }
            MySqlSourceConfig config =
                    new MySqlSourceConfigFactory()
                            .hostname("localhost")
                            .username("user")
                            .password("password")
                            .databaseList("test")
                            .tableList("test.orders")
                            .serverTimeZone("UTC")
                            .createConfig(0);
            return (R)
                    new BinlogSplitReader(config, 0) {
                        @Override
                        public void submitSplit(MySqlSplit split) {
                            submitted();
                        }

                        @Override
                        public void close() {
                            getExecutorService().shutdownNow();
                            closed.incrementAndGet();
                        }
                    };
        }

        private SourceRecord watermark(int index) {
            if (pollStarted != null) {
                pollStarted.countDown();
                try {
                    unblockPoll.await();
                } catch (InterruptedException interrupted) {
                    pollInterrupted.countDown();
                    Thread.currentThread().interrupt();
                }
            }
            if (!emitWatermarks || (index == 0 && !finishFirstSplit.get())) {
                return null;
            }
            return WatermarkEvent.create(
                    Map.of(),
                    "test",
                    "orders:" + index,
                    WatermarkKind.HIGH,
                    PostgresOffset.INITIAL_OFFSET);
        }

        private void submitted() {
            if (failSubmit) {
                throw new IllegalStateException("submit failed");
            }
            if (submitStarted != null) {
                submitStarted.countDown();
                try {
                    assertTrue(finishSubmit.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    // Simulate a driver which stays in configure() after interruption.
                    submitInterrupted.countDown();
                    assertTrue(com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly(
                            finishSubmit, 5, TimeUnit.SECONDS));
                }
            }
        }
    }
}
