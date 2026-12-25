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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.ConnectorTaskScheduler;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison.Operator;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeCommitEntryType;
import org.apache.doris.thrift.TDeltaLakeDeleteTargetFile;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.StringType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

class DeltaLakeDeleteConflictCheckerTest extends DeltaLakeWriteTestBase {
    private static final String A = "p=a/one%20file.parquet";
    private static final String B = "p=b/other.parquet";
    private static final String OTHER = "p=b/added.parquet";
    private static final String DOMAIN = "delta.rowTracking";
    private static final ConnectorColumnRef P = new ConnectorColumnRef("p", ConnectorType.of("STRING"));
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final TestingConnectorSession session = new TestingConnectorSession(QUERY) {
        @Override
        public ConnectorTaskScheduler getTaskScheduler(ConnectorTaskScheduler.Stage stage) {
            return new ConnectorTaskScheduler() {
                @Override
                public boolean isClosed() {
                    return cancelled.get();
                }

                @Override
                public void execute(Runnable task) {
                    throw new AssertionError("DELETE must not schedule a task to observe cancellation");
                }

                @Override
                public boolean tryExecute(Runnable task, Consumer<Throwable> failed, Runnable onSpace) {
                    throw new AssertionError();
                }

                @Override
                public void removeSpaceListener(Runnable onSpace) {
                    throw new AssertionError();
                }
            };
        }
    };
    private Snapshot base;
    private DeltaLakeTableHandle handle;
    private DeltaLakeDeleteScan scan;

    private static Map<String, Object> add(String path, String partition, boolean dataChange) {
        return Map.of("add", Map.of("path", path, "size", 46, "modificationTime", 12,
                "partitionValues", Map.of("p", partition), "stats", "{\"numRecords\":2}", "dataChange", dataChange));
    }

    private static Map<String, Object> tracked(String path, String partition, long first, long version) {
        return Map.of("add", Map.of("path", path, "size", 46, "modificationTime", 12, "dataChange", true,
                "partitionValues", Map.of("p", partition), "stats", "{\"numRecords\":2}",
                "baseRowId", first, "defaultRowCommitVersion", version));
    }

    private static Map<String, Object> domain(long value) {
        return Map.of("domainMetadata", Map.of("domain", DOMAIN, "removed", false,
                "configuration", "{\"rowIdHighWaterMark\":" + value + "}"));
    }

    private static Map<String, Object> info(int version) {
        return Map.of("commitInfo", Map.of("txnId", "concurrent-" + version, "isBlindAppend", true));
    }

    private static Map<String, Object> remove(String path, boolean changed) {
        return Map.of("remove", Map.of("path", path, "deletionTimestamp", 1, "dataChange", changed));
    }

    private DeltaLakeMetadataDelete filter(String value) {
        return new DeltaLakeMetadataDelete(base, ZoneOffset.UTC,
                new ConnectorComparison(Operator.EQ, P, ConnectorLiteral.ofString(value)));
    }

    private TDeltaLakeDeleteTargetFile target(String path) {
        return new TDeltaLakeDeleteTargetFile().setOriginalFilePath(path).setNumRecords(2).setFileSize(46)
                .setPartitionValues(List.of(path.equals(A) ? "a" : "b")).setPartitionNullMask(List.of(false));
    }

    private void seed(boolean tracking) throws Exception {
        seed(tracking, 0, 3);
    }

    private void seed(boolean tracking, long first, long watermark) throws Exception {
        seed(tracking, first, watermark, WriteOperation.DELETE);
    }

    private void seed(boolean tracking, long first, long watermark, WriteOperation operation) throws Exception {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.partitioned(List.of(new Column("p"))),
                tracking ? Map.of("delta.enableRowTracking", "true") : Map.of(), null);
        if (tracking) {
            log(1, tracked(A, "a", first, 1), tracked(B, "b", 2, 1), domain(watermark));
        } else {
            log(1, add(A, "a", true), add(B, "b", true));
        }
        base = latest();
        handle = new DeltaLakeTableHandle("db", "test", base);
        scan = DeltaLakeStatementScope.beginRowChange(session, handle, runtime, base, operation);
        DeltaLakeStatementScope.recordRead(session, handle, runtime);
        scan.complete(Map.of(A, target(A)), filter("a"));
    }

    private DeltaLakeConnectorTransaction metadata(Snapshot snapshot) throws Exception {
        var removals = DeltaKernelCompat.metadataDelete(runtime.engine, snapshot, filter("a"), () -> false)
                .orElseThrow();
        var txn = new DeltaLakeConnectorTransaction(10, runtime, QUERY);
        txn.beginMetadataDelete(snapshot, removals, null,
                new DeltaLakeUnityCatalog.WriteStorage(runtime.engine, runtime.fileIO(), Map.of()), scan,
                DeltaLakeStatementScope.readFence(session, handle, runtime), invalidations::incrementAndGet);
        return txn;
    }

    private DeltaLakeConnectorTransaction rewrite(Snapshot snapshot) throws Exception {
        var reports = new DeltaLakeRowChangeReports(base.getPath(), QUERY, scan.candidates(), 0,
                DeltaLakeWriteSchema.from(base), false);
        var txn = new DeltaLakeConnectorTransaction(10, runtime, QUERY);
        txn.beginRowChange(snapshot, null,
                new DeltaLakeUnityCatalog.WriteStorage(runtime.engine, runtime.fileIO(), Map.of()), scan,
                DeltaLakeStatementScope.readFence(session, handle, runtime), reports, invalidations::incrementAndGet);
        txn.addCommitData(serialize(new TDeltaLakeCommitData().setReferencedDataFilePath(A)
                .setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE).setSourceNumRecords(2).setAffectedRows(1)));
        txn.addCommitData(serialize(data("p=a/" + name(QUERY, 1), List.of("a"))
                .setEntryType(TDeltaLakeCommitEntryType.ADD_DATA_FILE).setReferencedDataFilePath(A)));
        return txn;
    }

    @Test
    void queryCancellationAfterAllFragmentsArrivePreventsPublicationAndReclaimsUncommittedFiles() throws Exception {
        seed(false);
        var txn = rewrite(base);
        var output = table.resolve("p=a/" + name(QUERY, 1));
        Assertions.assertTrue(Files.isRegularFile(output));
        cancelled.set(true);
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("cancelled before publication"));
        Assertions.assertFalse(Files.exists(output));
        Assertions.assertFalse(Files.exists(version(2)));
    }

    @Test
    void checksEveryVersionBeforeTheFirstAttemptAndKeepsOriginalActions() throws Exception {
        seed(false);
        var txn = metadata(base);
        log(2, info(2), add(OTHER, "b", true));
        log(3, info(3), remove(B, false), add("p=b/compact.parquet", "b", false));
        txn.commit();
        Assertions.assertEquals(2, txn.getUpdateCnt());
        Assertions.assertEquals(4, latest().getVersion());
        Assertions.assertEquals(1, actions(4, "remove").size());
        Assertions.assertEquals(A, actions(4, "remove").get(0).get("path").asText());
        Assertions.assertEquals(1, actions(4, "commitInfo").get(0).get("readVersion").asLong());
    }

    @Test
    void repeatedTargetScanCannotRetryAcrossAnUnrelatedPartitionCommit() throws Exception {
        seed(false);
        scan.complete(Map.of(), filter("a"));
        var reads = scan.readSet();
        Assertions.assertTrue(reads.paths().contains(A));
        Assertions.assertTrue(reads.partitions().test(Map.of("p", "a")));
        Assertions.assertFalse(reads.partitions().test(Map.of("p", "b")));

        var txn = metadata(base);
        log(2, info(2), add(OTHER, "b", true));
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("additional self-read"), failure::getMessage);
        Assertions.assertFalse(Files.exists(version(3)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateValidatesTheOriginalReadPartitionBeforeReusingPostimages(boolean overlap) throws Exception {
        seed(false, 0, 3, WriteOperation.UPDATE);
        var reports = new DeltaLakeRowChangeReports(base.getPath(), QUERY, scan.candidates(), 0,
                DeltaLakeWriteSchema.from(base), false, WriteOperation.UPDATE, false);
        var txn = new DeltaLakeConnectorTransaction(11, runtime, QUERY);
        txn.beginRowChange(base, null, new DeltaLakeUnityCatalog.WriteStorage(
                runtime.engine, runtime.fileIO(), Map.of()), scan,
                DeltaLakeStatementScope.readFence(session, handle, runtime), reports, invalidations::incrementAndGet);
        txn.addCommitData(serialize(new TDeltaLakeCommitData().setReferencedDataFilePath(A)
                .setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE)
                .setSourceNumRecords(2).setAffectedRows(1).setUpdatedRows(1)));
        txn.addCommitData(serialize(data("p=a/" + name(QUERY, 1), List.of("a"))
                .setEntryType(TDeltaLakeCommitEntryType.ADD_DATA_FILE).setReferencedDataFilePath(A)));
        txn.addCommitData(serialize(data("p=b/" + name(QUERY, 2), List.of("b"))
                .setEntryType(TDeltaLakeCommitEntryType.ADD_DATA_FILE).setUpdatedRows(1)));
        if (overlap) {
            log(2, info(2), add("p=a/phantom.parquet", "a", true));
            var error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(error.getMessage().contains("UPDATE conflicts with version 2"), error.getMessage());
            Assertions.assertFalse(Files.exists(version(3)));
            Assertions.assertFalse(Files.exists(table.resolve("p=b/" + name(QUERY, 2))));
        } else {
            log(2, info(2), add(OTHER, "b", true));
            txn.commit();
            Assertions.assertEquals(1, txn.getUpdateCnt());
            Assertions.assertEquals(2, actions(3, "add").size());
            Assertions.assertEquals(1, actions(3, "commitInfo").get(0).get("readVersion").asLong());
            Assertions.assertEquals("UPDATE", actions(3, "commitInfo").get(0).get("operation").asText());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"blind", "missingBlindTag", "oldDv", "optimize", "absolute", "read", "domain",
            "transientSchema", "protocol", "selfRead", "unfiltered", "or", "union", "missingPartition", "empty"})
    void conflictsIncludeTransientChangesAndReadsBeyondTheWriteSet(String scenario) throws Exception {
        seed(false);
        switch (scenario) {
            case "read" -> scan.complete(Map.of(B, target(B)), filter("b"));
            case "union" -> scan.complete(Map.of(), filter("b"));
            case "unfiltered" -> scan.complete(Map.of(), null);
            case "selfRead" -> scan.recordAdditionalRead();
            case "or" -> {
                ConnectorExpression predicate = new ConnectorOr(List.of(
                        new ConnectorComparison(Operator.EQ, P, ConnectorLiteral.ofString("a")),
                        new ConnectorComparison(Operator.GT,
                                new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(0))));
                scan.recordPredicate(new DeltaLakeMetadataDelete(base, ZoneOffset.UTC, predicate));
            }
            default -> { }
        }
        if (List.of("read", "union", "unfiltered").contains(scenario)) {
            var reads = scan.readSet();
            Assertions.assertTrue(reads.partitions().test(Map.of("p", "a")));
            Assertions.assertTrue(reads.partitions().test(Map.of("p", "b")));
            Assertions.assertEquals("unfiltered".equals(scenario), reads.partitions().test(Map.of("p", "c")));
            Assertions.assertEquals("read".equals(scenario), reads.paths().contains(B));
        }
        var txn = metadata(base);
        switch (scenario) {
            case "blind" -> log(2, info(2), add("p=a/new.parquet", "a", true));
            case "missingBlindTag" -> log(2, add("p=a/new.parquet", "a", true));
            case "oldDv" -> log(2, remove(A, true), add(A, "a", true));
            case "optimize" -> log(2, remove(A, false), add("p=a/compact.parquet", "a", false));
            case "absolute" -> log(2, remove(table.resolve("p=a/one file.parquet").toUri().toString(), false));
            case "read" -> log(2, remove(B, false));
            case "domain" -> log(2, Map.of("domainMetadata", Map.of("domain", "custom", "removed", false,
                    "configuration", "{}")));
            case "transientSchema" -> {
                var original = (ObjectNode) actions(0, "metaData").get(0);
                log(2, Map.of("metaData", original.deepCopy().put("description", "intermediate")));
                log(3, Map.of("metaData", original));
            }
            case "protocol" -> log(2, Map.of("protocol", actions(0, "protocol").get(0)));
            case "missingPartition" -> log(2, Map.of("add", Map.of("path", OTHER, "size", 10,
                    "modificationTime", 5, "dataChange", true)));
            case "empty" -> log(2);
            default -> log(2, info(2), add(OTHER, "b", true));
        }
        var failure = Assertions.assertThrows(RuntimeException.class, txn::commit);
        if (!List.of("empty", "missingPartition").contains(scenario)) {
            Assertions.assertTrue(failure.getMessage().contains("version 2"), failure::getMessage);
        }
        Assertions.assertFalse(Files.exists(version("transientSchema".equals(scenario) ? 4 : 3)));
    }

    @Test
    void detectsGapsAndConflictsBetweenTwoDisjointVersions() throws Exception {
        seed(false);
        var txn = metadata(base);
        log(2, info(2), add(OTHER, "b", true));
        log(3, info(3), add("p=a/new.parquet", "a", true));
        log(4, info(4), add("p=c/more.parquet", "c", true));
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("version 3"), failure::getMessage);
        Assertions.assertFalse(Files.exists(version(5)));
        Files.delete(version(3));
        Assertions.assertThrows(RuntimeException.class, () -> metadata(base).commit());
        Assertions.assertFalse(Files.exists(version(5)));
    }

    @Test
    void twoCollisionsUseDistinctReceiptsAndRecoverTheFinalLostResponseOnlyOnce() throws Exception {
        seed(false);
        var versions = new ArrayList<Long>();
        var identities = new HashSet<String>();
        var txn = rewrite(withCommitter(base, (engine, actions, meta) -> {
            versions.add(meta.getVersion());
            identities.add(DeltaKernelCompat.transactionId(meta));
            if (versions.size() < 3) {
                int n = (int) meta.getVersion();
                Assertions.assertDoesNotThrow(() -> log(n, info(n), add("p=b/" + n + ".parquet", "b", true)));
            }
            base.getCommitter().commit(engine, actions, meta);
            throw new CommitFailedException(true, true, "lost response after commit");
        }));
        txn.commit();
        txn.commit();
        Assertions.assertEquals(List.of(2L, 3L, 4L), versions);
        Assertions.assertEquals(3, identities.size());
        Assertions.assertEquals(1, txn.getUpdateCnt());
        Assertions.assertEquals(1, actions(4, "add").size());
        Assertions.assertEquals(1, actions(4, "remove").size());
        Assertions.assertTrue(Files.isRegularFile(table.resolve("p=a/" + name(QUERY, 1))));
        Assertions.assertFalse(Files.exists(version(5)));
    }

    @Test
    void repeatedConflictsStopAfterFiveRetriesAndReclaimOnlyOurOutput() throws Exception {
        seed(false);
        var calls = new AtomicInteger();
        var txn = rewrite(withCommitter(base, (engine, actions, meta) -> {
            int n = (int) meta.getVersion();
            calls.incrementAndGet();
            Assertions.assertDoesNotThrow(() -> log(n, info(n), add("p=b/" + n + ".parquet", "b", true)));
            return base.getCommitter().commit(engine, actions, meta);
        }));
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("exhausted 5 retries"), failure::getMessage);
        Assertions.assertEquals(6, calls.get());
        Assertions.assertEquals(7, latest().getVersion());
        Assertions.assertFalse(Files.exists(table.resolve("p=a/" + name(QUERY, 1))));
    }

    @Test
    void uncertainSecondAttemptRetainsTheFileAndDoesNotIssueAThird() throws Exception {
        seed(false);
        var calls = new AtomicInteger();
        var txn = rewrite(withCommitter(base, (engine, actions, meta) -> {
            if (calls.incrementAndGet() == 1) {
                Assertions.assertDoesNotThrow(() -> log(2, info(2), add(OTHER, "b", true)));
                return base.getCommitter().commit(engine, actions, meta);
            }
            throw unknown(meta.getVersion());
        }));
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("commit state is unknown"), failure::getMessage);
        txn.rollback();
        Assertions.assertEquals(2, calls.get());
        Assertions.assertTrue(Files.exists(table.resolve("p=a/" + name(QUERY, 1))));
        Assertions.assertFalse(Files.exists(version(3)));
    }

    @ParameterizedTest
    @ValueSource(longs = {4, Long.MAX_VALUE})
    void rejectsRewriteWhenTheSourceRangeExceedsTheBaseWatermark(long first) throws Exception {
        // A owns two physical positions. Even a single survivor can retain the second ID.
        seed(true, first, first);
        var txn = rewrite(base);
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("row identity"), failure::getMessage);
        Assertions.assertFalse(Files.exists(version(2)));
        Assertions.assertFalse(Files.exists(table.resolve("p=a/" + name(QUERY, 1))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void fullUpdateRetainsTheSourceRangeEvenWithoutSurvivors(boolean vectors) throws Exception {
        seed(true, 4, 4, WriteOperation.UPDATE);
        var reports = new DeltaLakeRowChangeReports(base.getPath(), QUERY, scan.candidates(), 0,
                DeltaLakeWriteSchema.from(base), false, WriteOperation.UPDATE, vectors);
        var txn = new DeltaLakeConnectorTransaction(11, runtime, QUERY);
        txn.beginRowChange(base, null, new DeltaLakeUnityCatalog.WriteStorage(
                runtime.engine, runtime.fileIO(), Map.of()), scan,
                DeltaLakeStatementScope.readFence(session, handle, runtime), reports, invalidations::incrementAndGet);
        txn.addCommitData(serialize(new TDeltaLakeCommitData().setReferencedDataFilePath(A)
                .setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE)
                .setSourceNumRecords(2).setAffectedRows(2).setUpdatedRows(2)));
        for (int i = 1; i <= 2; i++) {
            txn.addCommitData(serialize(data("p=b/" + name(QUERY, i), List.of("b"))
                    .setEntryType(TDeltaLakeCommitEntryType.ADD_DATA_FILE).setUpdatedRows(1)));
        }
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("row identity for UPDATE"), failure::getMessage);
        Assertions.assertFalse(Files.exists(version(2)));
    }

    @Test
    void fullRemovalDoesNotRetainTheSourceRange() throws Exception {
        seed(true, 4, 4);
        var reports = new DeltaLakeRowChangeReports(base.getPath(), QUERY, scan.candidates(), 0,
                DeltaLakeWriteSchema.from(base), false);
        reports.add(new TDeltaLakeCommitData().setReferencedDataFilePath(A)
                .setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE).setSourceNumRecords(2).setAffectedRows(2));
        reports.validateComplete();
        var deletion = DeltaKernelCompat.rowChanges(runtime.engine, base, reports, Map.of(), Map.of(),
                path -> path, () -> false);
        Assertions.assertEquals(2, deletion.affectedRows());
    }

    @Test
    void acceptsRewriteWhenTheSourceEndsAtTheWatermark() throws Exception {
        seed(true, 4, 5);
        rewrite(base).commit();
        Assertions.assertEquals(6, actions(2, "add").get(0).get("baseRowId").asLong());
    }

    @Test
    void rewriteCanAllocateTheLastRowId() throws Exception {
        seed(true, 0, Long.MAX_VALUE - 1);
        rewrite(base).commit();
        Assertions.assertEquals(Long.MAX_VALUE, actions(2, "add").get(0).get("baseRowId").asLong());
        Assertions.assertEquals(Long.MAX_VALUE, DeltaLakeDeleteConflictChecker.highWatermark(latest()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rewriteRejectsExhaustedRowIdsOnEveryAttempt(boolean concurrent) throws Exception {
        seed(true, 0, concurrent ? 3 : Long.MAX_VALUE);
        var txn = rewrite(base);
        if (concurrent) {
            log(2, info(2), tracked(OTHER, "b", Long.MAX_VALUE - 1, 2), domain(Long.MAX_VALUE));
        }
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("row ID allocation overflow"), failure::getMessage);
        Assertions.assertFalse(Files.exists(version(concurrent ? 3 : 2)));
        Assertions.assertFalse(Files.exists(table.resolve("p=a/" + name(QUERY, 1))));
    }

    @Test
    void rowTrackingRetriesAllocateNewDefaultsAboveTheLatestWatermark() throws Exception {
        seed(true);
        var txn = rewrite(base);
        log(2, info(2), tracked(OTHER, "b", 4, 2), domain(5));
        txn.commit();
        var add = actions(3, "add").get(0);
        Assertions.assertEquals(6, add.get("baseRowId").asLong());
        Assertions.assertEquals(3, add.get("defaultRowCommitVersion").asLong());
        Assertions.assertEquals(6, JSON.readTree(latest().getDomainMetadata(DOMAIN).orElseThrow())
                .get("rowIdHighWaterMark").asLong());
        Assertions.assertEquals(1, txn.getUpdateCnt());
    }

    @Test
    void incompleteConcurrentWatermarkCannotAllocateOverlappingRowIds() throws Exception {
        seed(true);
        var txn = rewrite(base);
        // File owns IDs 4 and 5. Allocating the replacement from the claimed watermark would reuse 5.
        log(2, info(2), tracked(OTHER, "b", 4, 2), domain(4));
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("exceed the row tracking high watermark"),
                failure::getMessage);
        Assertions.assertFalse(Files.exists(version(3)));
        Assertions.assertFalse(Files.exists(table.resolve("p=a/" + name(QUERY, 1))));
    }

    @Test
    void decliningHighWatermarkAndUnsupportedIsolationAbortBeforeMutation() throws Exception {
        seed(true);
        var txn = metadata(base);
        log(2, domain(1));
        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        var metadata = (ObjectNode) actions(0, "metaData").get(0);
        ((ObjectNode) metadata.get("configuration")).put("delta.isolationLevel", "WriteSerializable");
        log(3, Map.of("metaData", metadata));
        var failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.validateRowChange(latest(), DeltaLakeCatalogType.FILESYSTEM,
                        WriteOperation.DELETE));
        Assertions.assertTrue(failure.getMessage().contains("isolation level"));
        Assertions.assertFalse(Files.exists(version(4)));
    }
}
