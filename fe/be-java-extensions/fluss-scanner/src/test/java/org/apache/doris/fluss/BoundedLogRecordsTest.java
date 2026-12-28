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

package org.apache.doris.fluss;

import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Cases where Fluss's public poll omits an empty successful server response. */
public class BoundedLogRecordsTest {

    private static final TableBucket BUCKET = new TableBucket(7L, 0);

    @Test
    public void pinnedLakeTailFailsWhenItsStartIsOnlyInTheLake() throws Exception {
        AtomicLong now = new AtomicLong();
        try (BoundedLogRecords records = records(100L, 120L, true,
                offset -> new BoundedLogRecords.ProbeResult(false, 120L), now)) {
            now.set(Duration.ofSeconds(6).toNanos());
            IOException failure = Assertions.assertThrows(IOException.class,
                    () -> records.poll(Duration.ZERO));
            Assertions.assertTrue(failure.getMessage().contains("[100, 120)"), failure.getMessage());
            Assertions.assertTrue(failure.getMessage().contains("local or remote"), failure.getMessage());
        }
    }

    @Test
    public void flussOnlyLakeReadFailsInsteadOfHidingLocallyRetainedRows() throws Exception {
        AtomicLong now = new AtomicLong();
        try (BoundedLogRecords records = records(0L, 120L, true,
                offset -> new BoundedLogRecords.ProbeResult(false, 120L), now)) {
            now.set(Duration.ofSeconds(6).toNanos());
            IOException failure = Assertions.assertThrows(IOException.class,
                    () -> records.poll(Duration.ZERO));
            Assertions.assertTrue(failure.getMessage().contains("offset 0"), failure.getMessage());
        }
    }

    @Test
    public void retainedRemoteSegmentIsNotMisclassifiedAsMissing() throws Exception {
        AtomicLong now = new AtomicLong();
        AtomicInteger probes = new AtomicInteger();
        try (BoundedLogRecords records = records(100L, 120L, true, offset -> {
            probes.incrementAndGet();
            return new BoundedLogRecords.ProbeResult(true, 120L);
        }, now)) {
            now.set(Duration.ofSeconds(6).toNanos());
            Assertions.assertTrue(records.poll(Duration.ZERO).isEmpty());
            Assertions.assertFalse(records.isFinished());
            Assertions.assertEquals(1, probes.get());
            now.set(Duration.ofMinutes(2).plusSeconds(1).toNanos());
            Assertions.assertTrue(records.poll(Duration.ZERO).isEmpty());
            Assertions.assertFalse(records.isFinished());
            Assertions.assertEquals(2, probes.get());
        }
    }

    @Test
    public void oldEarliestSentinelFinishesWhenNonLakeBucketHasExpired() throws Exception {
        AtomicLong now = new AtomicLong();
        try (BoundedLogRecords records = records(LogScanner.EARLIEST_OFFSET, 12L, false,
                offset -> new BoundedLogRecords.ProbeResult(false, 12L), now)) {
            now.set(Duration.ofSeconds(6).toNanos());
            Assertions.assertTrue(records.poll(Duration.ZERO).isEmpty());
            Assertions.assertTrue(records.isFinished());
        }
    }

    @Test
    public void initializationErrorReleasesTheRunningFetcher() {
        AtomicInteger closes = new AtomicInteger();
        LogScanner scanner = (LogScanner) Proxy.newProxyInstance(LogScanner.class.getClassLoader(),
                new Class<?>[] {LogScanner.class}, (proxy, method, args) -> {
                    Assertions.assertEquals("close", method.getName());
                    closes.incrementAndGet();
                    return null;
                });
        OutOfMemoryError failure = new OutOfMemoryError("injected initialization failure");
        Assertions.assertSame(failure, Assertions.assertThrows(OutOfMemoryError.class, () ->
                new BoundedLogRecords(scanner, BUCKET, 0, 1, false, "db.t", offset -> null, () -> {
                    throw failure;
                })));
        Assertions.assertEquals(1, closes.get());
    }

    @Test
    public void projectionRetryResumesAfterControlRecordsInTheSamePartition() throws Exception {
        TableBucket bucket = new TableBucket(7L, 42L, 0);
        TableDescriptor descriptor = TableDescriptor.builder()
                .schema(Schema.newBuilder().column("id", DataTypes.INT()).column("extra", DataTypes.INT()).build())
                .distributedBy(1).build();
        TableInfo info = TableInfo.of(TablePath.of("db", "t"), 7L, 2, descriptor, "data", 0, 0);
        AtomicInteger polls = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        LogScanner first = (LogScanner) Proxy.newProxyInstance(LogScanner.class.getClassLoader(),
                new Class<?>[] {LogScanner.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "subscribe":
                            Assertions.assertArrayEquals(new Object[] {42L, 0, 5L}, args);
                            return null;
                        case "poll":
                            if (polls.getAndIncrement() == 0) {
                                ScanRecord row = new ScanRecord(5, 0, ChangeType.INSERT, GenericRow.of(10));
                                return new ScanRecords(Map.of(bucket, List.of(row)), Map.of(bucket, 8L));
                            }
                            throw new FetchException("Unexpected error code INVALID_COLUMN_PROJECTION for bucket");
                        case "close":
                            Assertions.assertEquals(1, closes.incrementAndGet());
                            return null;
                        default:
                            throw new AssertionError(method);
                    }
                });
        AtomicLong resumed = new AtomicLong();
        LogScanner retry = (LogScanner) Proxy.newProxyInstance(LogScanner.class.getClassLoader(),
                new Class<?>[] {LogScanner.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "subscribe":
                            Assertions.assertEquals(1, closes.get());
                            Assertions.assertArrayEquals(new Object[] {42L, 0, 8L}, args);
                            resumed.set((long) args[2]);
                            return null;
                        case "poll":
                            ScanRecord row = new ScanRecord(resumed.get(), 0, ChangeType.INSERT, GenericRow.of(2, 20));
                            return new ScanRecords(Map.of(bucket, List.of(row)));
                        case "close":
                            Assertions.assertEquals(2, closes.incrementAndGet());
                            return null;
                        default:
                            throw new AssertionError(method);
                    }
                });
        Scan scan = (Scan) Proxy.newProxyInstance(Scan.class.getClassLoader(), new Class<?>[] {Scan.class},
                (proxy, method, args) -> {
                    Assertions.assertEquals("createLogScanner", method.getName());
                    return retry;
                });
        Table table = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> method.getName().equals("getTableInfo") ? info : scan);
        try (BoundedLogRecords records = new BoundedLogRecords(bucket, 5, 9, false, "db.t",
                offset -> null, System::nanoTime, table, new int[] {1}, first)) {
            Assertions.assertEquals(10, records.row(records.poll(Duration.ZERO).get(0)).getInt(0));
            Assertions.assertEquals(20, records.row(records.poll(Duration.ZERO).get(0)).getInt(0));
            Assertions.assertTrue(records.isFinished());
        }
        Assertions.assertEquals(2, closes.get());
    }

    private static BoundedLogRecords records(long start, long stop, boolean lakeEnabled,
            BoundedLogRecords.LogRangeProbe probe, AtomicLong now) {
        LogScanner scanner = (LogScanner) Proxy.newProxyInstance(LogScanner.class.getClassLoader(),
                new Class<?>[] {LogScanner.class}, (proxy, method, args) -> {
                    if ("poll".equals(method.getName())) {
                        return ScanRecords.EMPTY;
                    }
                    if ("subscribe".equals(method.getName()) || "close".equals(method.getName())) {
                        return null;
                    }
                    throw new AssertionError("Unexpected LogScanner call: " + method.getName());
                });
        return new BoundedLogRecords(scanner, BUCKET, start, stop, lakeEnabled,
                "db.t", probe, now::get);
    }
}
