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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeSelfCommitConflictTest extends DeltaLakeWriteTestBase {
    private Snapshot seed() throws Exception {
        Snapshot initial = create();
        try (var seed = txn(initial, "e-f")) {
            report(seed, "e-f", 1);
            seed.commit();
        }
        return latest();
    }

    private long coldRows() throws Exception {
        long count = 0;
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = DeltaLakeEngine.create(io);
            Snapshot snapshot = TableManager.loadSnapshot(location).build(engine);
            try (var files = DeltaLakeScanFiles.open(snapshot, engine, false, Optional.empty())) {
                while (files.hasNext()) {
                    try (var batches = engine.getParquetHandler().readParquetFiles(
                            Utils.singletonCloseableIterator(DeltaKernelCompat.fileStatus(files.next())), DATA,
                            Optional.empty())) {
                        while (batches.hasNext()) {
                            try (var rows = batches.next().getData().getRows()) {
                                while (rows.hasNext()) {
                                    Assertions.assertEquals(17, rows.next().getInt(0));
                                    count++;
                                }
                            }
                        }
                    }
                }
            }
        }
        return count;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void publishedOverwriteConflictMustRecoverAsSuccess(boolean deleteOnly) throws Exception {
        Snapshot base = seed();
        AtomicBoolean lost = new AtomicBoolean();
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            var result = base.getCommitter().commit(engine, actions, metadata);
            if (lost.compareAndSet(false, true)) {
                throw new CommitFailedException(true, true, "412 after successful publication");
            }
            return result;
        });
        try (var tx = txn(intercepted, QUERY,
                new DeltaLakeOverwrite(DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of(), ZoneOffset.UTC))) {
            if (!deleteOnly) {
                report(tx, QUERY, 1);
            }
            RuntimeException failure = null;
            try {
                tx.commit();
            } catch (RuntimeException caught) {
                failure = caught;
            }
            Assertions.assertTrue(Files.exists(version(2)), "the real committer published v2");
            Assertions.assertEquals(deleteOnly ? 0 : 1, coldRows());
            Assertions.assertNull(failure, "Published overwrite was reported failed: " + failure);
            Assertions.assertFalse(Files.exists(version(3)));
        }
    }

    @Test
    void publishedAppendConflictMustNotCommitTheSameActionsAtTheNextVersion() throws Exception {
        Snapshot base = seed();
        AtomicBoolean lost = new AtomicBoolean();
        AtomicInteger calls = new AtomicInteger();
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            calls.incrementAndGet();
            var result = base.getCommitter().commit(engine, actions, metadata);
            if (lost.compareAndSet(false, true)) {
                throw new CommitFailedException(true, true, "412 after successful publication");
            }
            return result;
        });
        try (var tx = txn(intercepted, QUERY)) {
            report(tx, QUERY, 1);
            tx.commit();
            Assertions.assertEquals(2, coldRows());
            Assertions.assertFalse(Files.exists(version(3)), "Duplicate commit: publications=" + calls.get()
                    + ", v2 adds=" + actions(2, "add").size() + ", v3 exists=" + Files.exists(version(3)));
            Assertions.assertEquals(1, calls.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"no-info", "missing-id", "blank-id"})
    void appendRetriesARealExternalCommitWithoutTransactionIdentity(String identity) throws Exception {
        Snapshot base = seed();
        AtomicInteger attempts = new AtomicInteger();
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            if (attempts.incrementAndGet() == 1) {
                try (var rival = txn(base, "c-e")) {
                    report(rival, "c-e", 1);
                    rival.commit();
                    var lines = new java.util.ArrayList<String>();
                    for (String line : Files.readAllLines(version(2))) {
                        var row = JSON.readTree(line);
                        if (row.has("commitInfo")) {
                            if ("no-info".equals(identity)) {
                                continue;
                            }
                            var info = (com.fasterxml.jackson.databind.node.ObjectNode) row.get("commitInfo");
                            if ("missing-id".equals(identity)) {
                                info.remove("txnId");
                            } else {
                                info.put("txnId", "  ");
                            }
                        }
                        lines.add(JSON.writeValueAsString(row));
                    }
                    Files.write(version(2), lines);
                } catch (Exception failure) {
                    throw new RuntimeException(failure);
                }
            }
            return base.getCommitter().commit(engine, actions, metadata);
        });
        try (var tx = txn(intercepted, QUERY)) {
            report(tx, QUERY, 1);
            tx.commit();
            Assertions.assertEquals(2, attempts.get());
            Assertions.assertEquals(3, latest().getVersion());
            Assertions.assertEquals(3, coldRows());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void recoveredAppendHasOneHistoryAndCdfEntryEvenForSelfReads(boolean selfRead) throws Exception {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.enableChangeDataFeed", "true"), null);
        try (var seed = txn(latest(), "e-f")) {
            report(seed, "e-f", 1);
            seed.commit();
        }
        Snapshot base = latest();
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            base.getCommitter().commit(engine, actions, metadata);
            throw new CommitFailedException(true, true, "Own conditional PUT conflict");
        });
        var session = new TestingConnectorSession(QUERY);
        var handle = new DeltaLakeTableHandle("db", "t", base);
        var fence = DeltaLakeStatementScope.readFence(session, handle, runtime);
        try (var tx = new DeltaLakeConnectorTransaction(1, runtime, QUERY)) {
            tx.beginWrite(intercepted, DeltaLakeWriteSchema.from(base), location, null, null,
                    new DeltaLakeUnityCatalog.WriteStorage(runtime.engine, runtime.fileIO(), Map.of()), fence,
                    invalidations::incrementAndGet);
            if (selfRead) {
                DeltaLakeStatementScope.recordRead(session, handle, runtime);
            }
            report(tx, QUERY, 1);
            tx.commit();
            Assertions.assertEquals(2, coldRows());
            Assertions.assertFalse(Files.exists(version(3)));
        } finally {
            session.getStatementScope().closeAll();
        }
        try (var connector = new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext()); var metadata = connector.getMetadata(null)) {
            var current = metadata.getTableHandle(null, "db", "t").orElseThrow();
            var history = metadata.getSysTableHandle(null, current, "history").orElseThrow();
            var historyRanges = connector.getScanPlanProvider(history).planScan(null,
                    org.apache.doris.connector.spi.scan.ConnectorScanRequest.builder(history,
                            List.copyOf(metadata.getColumnHandles(null, history).values())).build());
            long entries = 0;
            for (var range : historyRanges) {
                var format = new org.apache.doris.thrift.TTableFormatFileDesc();
                range.populateRangeParams(format, new org.apache.doris.thrift.TFileRangeDesc());
                for (var row : format.getDeltalakeParams().getSysTableBatch().getRows()) {
                    if (row.getCells().get(0).getInt64Val() == 2) {
                        entries++;
                    }
                }
            }
            Assertions.assertEquals(1, entries);
            var pin = metadata.resolveTimeTravel(null, current,
                    org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec.incremental(
                            Map.of("start_version", "2", "end_version", "2"))).orElseThrow();
            var changes = metadata.getSysTableHandle(null, current, "changes").orElseThrow();
            var selected = metadata.applySnapshot(null, changes, pin);
            var ranges = connector.getScanPlanProvider(selected).planScan(null,
                    org.apache.doris.connector.spi.scan.ConnectorScanRequest.builder(selected, List.of()).build());
            Assertions.assertEquals(1, ranges.size());
            var format = new org.apache.doris.thrift.TTableFormatFileDesc();
            ranges.get(0).populateRangeParams(format, new org.apache.doris.thrift.TFileRangeDesc());
            Assertions.assertEquals(2, format.getDeltalakeParams().getCdf().getCommitVersion());
            Assertions.assertEquals("insert", format.getDeltalakeParams().getCdf().getConstantChangeType());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ddlWithUnreadableOwnershipDoesNotReapplyOrClaimAlreadyExists(boolean create) throws Exception {
        Snapshot before = create ? null : seed();
        long target = create ? 0 : 2;
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = new DeltaLakeEngine(io) {
                @Override
                public JsonHandler getJsonHandler() {
                    return new DefaultJsonHandler(io) {
                        @Override
                        public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows, boolean overwrite)
                                throws IOException {
                            super.writeJsonFileAtomically(path, rows, overwrite);
                            if (path.endsWith(String.format("%020d.json", target))) {
                                var lines = new java.util.ArrayList<String>();
                                for (String line : Files.readAllLines(version(target))) {
                                    var row = JSON.readTree(line);
                                    if (row.has("commitInfo")) {
                                        ((com.fasterxml.jackson.databind.node.ObjectNode) row.get("commitInfo"))
                                                .remove("txnId");
                                    }
                                    lines.add(JSON.writeValueAsString(row));
                                }
                                Files.write(version(target), lines);
                                throw new FileAlreadyExistsException(path);
                            }
                        }
                    };
                }
            };
            var failure = Assertions.assertThrows(org.apache.doris.connector.spi.DorisConnectorException.class, () -> {
                if (create) {
                    DeltaKernelCompat.createTable(engine, location, DATA, DataLayoutSpec.noDataLayout(), Map.of(), null);
                } else {
                    DeltaLakeAlterTable.addColumns(engine, location, DeltaKernelCompat.tableId(before),
                            List.of(new ConnectorColumn("added", ConnectorType.of("INT"), "", true, null)), null);
                }
            });
            Assertions.assertEquals("08007", ((java.sql.SQLException) failure.getCause()).getSQLState());
            Assertions.assertTrue(Files.exists(version(target)));
            Assertions.assertFalse(Files.exists(version(target + 1)));
        }
    }

    @Test
    void retryConflictBeforeConsumingActionsUsesFullRecoveryChecksum() throws Exception {
        Snapshot base = seed();
        AtomicInteger attempts = new AtomicInteger();
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            if (attempts.incrementAndGet() == 1) {
                base.getCommitter().commit(engine, actions, metadata);
                throw new CommitFailedException(true, false, "First response lost");
            }
            // The same-version retry fails before touching (and potentially after closing) this iterator.
            try {
                actions.close();
            } catch (IOException failure) {
                throw new RuntimeException(failure);
            }
            throw new CommitFailedException(true, true, "Existing version on retry");
        });
        try (var tx = txn(intercepted, QUERY)) {
            report(tx, QUERY, 1);
            tx.commit();
            Assertions.assertEquals(2, attempts.get());
            Assertions.assertFalse(Files.exists(version(3)));
            Assertions.assertEquals(2, coldRows());
            var checksum = JSON.readTree(Files.readString(table.resolve("_delta_log/00000000000000000002.crc")));
            Assertions.assertEquals(2, checksum.path("numFiles").asLong());
            Assertions.assertEquals(Files.size(table.resolve(name("e-f", 1)))
                    + Files.size(table.resolve(name(QUERY, 1))), checksum.path("tableSizeBytes").asLong());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"checksum", "checkpoint"})
    void failedRecoveryHooksCannotTurnConfirmedCommitIntoFailure(String hook) throws Exception {
        runtime.close();
        AtomicBoolean failHooks = new AtomicBoolean();
        AtomicInteger hookFailures = new AtomicInteger();
        runtime = new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                new RecordingConnectorContext(), io -> new DeltaLakeEngine(io) {
                    @Override
                    public JsonHandler getJsonHandler() {
                        return new DefaultJsonHandler(io) {
                            @Override
                            public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows,
                                    boolean overwrite) throws IOException {
                                if (failHooks.get() && "checksum".equals(hook) && path.endsWith(".crc")) {
                                    hookFailures.incrementAndGet();
                                    throw new IOException("Injected recovery checksum failure");
                                }
                                super.writeJsonFileAtomically(path, rows, overwrite);
                            }
                        };
                    }

                    @Override
                    public io.delta.kernel.engine.ParquetHandler getParquetHandler() {
                        var delegate = super.getParquetHandler();
                        return (io.delta.kernel.engine.ParquetHandler) java.lang.reflect.Proxy.newProxyInstance(
                                getClass().getClassLoader(), new Class<?>[] {io.delta.kernel.engine.ParquetHandler.class},
                                (object, method, args) -> {
                                    if (failHooks.get() && "checkpoint".equals(hook)
                                            && method.getName().equals("writeParquetFileAtomically")
                                            && args[0].toString().endsWith(".checkpoint.parquet")) {
                                        hookFailures.incrementAndGet();
                                        throw new IOException("Injected recovery checkpoint failure");
                                    }
                                    try {
                                        return method.invoke(delegate, args);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
                    }
                });
        Snapshot first = seed();
        DeltaKernelCompat.updateProperties(runtime.engine, location, DeltaKernelCompat.tableId(first),
                Map.of("delta.checkpointInterval", "3"));
        Snapshot base = latest();
        failHooks.set(true);
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            base.getCommitter().commit(engine, actions, metadata);
            throw new CommitFailedException(true, true, "Own conflict before hooks");
        });
        try (var tx = txn(intercepted, QUERY)) {
            report(tx, QUERY, 1);
            tx.commit();
            Assertions.assertEquals(3, latest().getVersion());
            Assertions.assertTrue(hookFailures.get() > 0, "the recovery hook failure must actually be reached");
            Assertions.assertFalse(Files.exists(version(4)));
            Assertions.assertEquals(2, coldRows());
            Assertions.assertTrue(Files.exists(table.resolve(name(QUERY, 1))));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reporterCannotReplaceConfirmedSuccess(boolean error) throws Exception {
        runtime.close();
        AtomicBoolean failReports = new AtomicBoolean();
        runtime = new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                new RecordingConnectorContext(), io -> new DeltaLakeEngine(io) {
                    @Override
                    public List<io.delta.kernel.engine.MetricsReporter> getMetricsReporters() {
                        return List.of(report -> {
                            if (failReports.get() && report instanceof io.delta.kernel.metrics.TransactionReport) {
                                if (error) {
                                    throw new AssertionError("Reporter hid the outcome signal");
                                }
                                throw new IllegalStateException("Reporter hid the outcome signal");
                            }
                        });
                    }
                });
        Snapshot base = seed();
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            base.getCommitter().commit(engine, actions, metadata);
            failReports.set(true);
            throw new CommitFailedException(true, true, "Response lost");
        });
        try (var tx = txn(intercepted, QUERY)) {
            report(tx, QUERY, 1);
            tx.commit();
            Assertions.assertFalse(Files.exists(version(3)));
            Assertions.assertEquals(2, coldRows());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing-id", "same-add-other-id", "probe-io", "recreated"})
    void ambiguousConflictStopsKernelRetriesAndRetainsEveryOutput(String ambiguity) throws Exception {
        Snapshot base = seed();
        AtomicInteger calls = new AtomicInteger();
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            calls.incrementAndGet();
            base.getCommitter().commit(engine, actions, metadata);
            try {
                if ("missing-id".equals(ambiguity) || "same-add-other-id".equals(ambiguity)) {
                    var lines = new java.util.ArrayList<String>();
                    for (String line : Files.readAllLines(version(2))) {
                        var row = JSON.readTree(line);
                        if (row.has("commitInfo")) {
                            var info = (com.fasterxml.jackson.databind.node.ObjectNode) row.get("commitInfo");
                            if ("missing-id".equals(ambiguity)) {
                                info.remove("txnId");
                            } else {
                                info.put("txnId", "rival");
                            }
                        }
                        lines.add(JSON.writeValueAsString(row));
                    }
                    Files.write(version(2), lines);
                } else if ("recreated".equals(ambiguity)) {
                    Files.move(table.resolve("_delta_log"), table.resolve("_old_log"));
                    DeltaLakeTestTables.commit(table, 0, "replacement", DATA);
                }
            } catch (IOException failure) {
                throw new RuntimeException(failure);
            }
            throw new CommitFailedException(true, true, "Ambiguous conflict");
        });
        // Probe IO uses the actual transaction engine; fail only after publication.
        if ("probe-io".equals(ambiguity)) {
            intercepted = withCommitter(base, (engine, actions, metadata) -> {
                calls.incrementAndGet();
                base.getCommitter().commit(engine, actions, metadata);
                try {
                    Files.move(table.resolve("_delta_log"), table.resolve("_inaccessible_log"));
                } catch (IOException failure) {
                    throw new RuntimeException(failure);
                }
                throw new CommitFailedException(true, true, "Probe storage unavailable");
            });
        }
        try (var tx = txn(intercepted, QUERY)) {
            report(tx, QUERY, 1);
            var output = table.resolve(name(QUERY, 1));
            var failure = Assertions.assertThrows(org.apache.doris.connector.spi.DorisConnectorException.class, tx::commit);
            Assertions.assertEquals("08007", ((java.sql.SQLException) failure.getCause()).getSQLState());
            Assertions.assertEquals(1, calls.get());
            Assertions.assertTrue(Files.exists(output));
            Assertions.assertFalse(Files.exists(version(3)));
        }
    }

    @Test
    void publishedAlterConflictMustNotReapplyTheColumnAddition() throws Exception {
        Snapshot base = seed();
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = lostResponseEngine(io, 2);
            RuntimeException failure = null;
            try {
                DeltaLakeAlterTable.addColumns(engine, location, DeltaKernelCompat.tableId(base),
                        List.of(new ConnectorColumn("added", ConnectorType.of("INT"), "", true, null)), null);
            } catch (RuntimeException caught) {
                failure = caught;
            }
            Assertions.assertTrue(latest().getSchema().fieldNames().contains("added"));
            Assertions.assertEquals(2, latest().getVersion());
            Assertions.assertNull(failure, "Published ALTER was reported failed: " + failure);
        }
    }

    @Test
    void publishedCreateConflictMustReturnItsActualCreationIdentity() throws Exception {
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = lostResponseEngine(io, 0);
            DeltaKernelCompat.CreateResult created = null;
            RuntimeException failure = null;
            try {
                created = DeltaKernelCompat.createTable(engine, location, DATA, DataLayoutSpec.noDataLayout(),
                        Map.of(), null);
            } catch (RuntimeException caught) {
                failure = caught;
            }
            Snapshot published = latest();
            Assertions.assertEquals(0, published.getVersion());
            Assertions.assertNull(failure, "Published CREATE was reported failed: " + failure);
            Assertions.assertEquals(DeltaKernelCompat.tableId(published), created.id());
            Assertions.assertEquals(DeltaKernelCompat.writeFingerprint(published), created.writeFingerprint());
        }
    }

    private DeltaLakeEngine lostResponseEngine(DeltaLakeFileIO io, long target) {
        AtomicBoolean lost = new AtomicBoolean();
        return new DeltaLakeEngine(io) {
            @Override
            public JsonHandler getJsonHandler() {
                return new DefaultJsonHandler(io) {
                    @Override
                    public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows, boolean overwrite)
                            throws IOException {
                        super.writeJsonFileAtomically(path, rows, overwrite);
                        if (path.endsWith(String.format("%020d.json", target)) && lost.compareAndSet(false, true)) {
                            throw new FileAlreadyExistsException(path);
                        }
                    }
                };
            }
        };
    }
}
