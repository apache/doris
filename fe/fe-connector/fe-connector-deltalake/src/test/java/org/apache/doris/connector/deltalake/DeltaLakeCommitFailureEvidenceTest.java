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

import org.apache.doris.connector.spi.DorisConnectorException;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.MetricsReporter;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.TableAlreadyExistsException;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.metrics.TransactionReport;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

class DeltaLakeCommitFailureEvidenceTest extends DeltaLakeWriteTestBase {
    private static Stream<Arguments> ddlFailures() {
        return Stream.of(false, true).flatMap(create -> Stream.of(403, 503).flatMap(status ->
                Stream.of("none", "conflict", "unknown", "wrapper", "error")
                        .map(reporter -> Arguments.of(create, status, reporter))));
    }

    private Throwable reporter(String mode, CommitFailedException original) {
        return switch (mode) {
            case "none" -> null;
            case "conflict" -> new ConcurrentWriteException("Reporter replacement");
            case "unknown" -> new CommitStateUnknownException(1, 1, original);
            case "wrapper" -> new IllegalStateException("Reporter wrapper", original);
            case "error" -> new AssertionError("Reporter replacement");
            default -> throw new AssertionError(mode);
        };
    }

    private void reportFailure(Throwable failure) {
        if (failure instanceof Error error) {
            throw error;
        }
        throw (RuntimeException) failure;
    }

    @ParameterizedTest
    @MethodSource("ddlFailures")
    void otherReceiptCannotTurnNonConflictIntoAlreadyExistsOrRetry(boolean create, int status, String reporterMode)
            throws Exception {
        Snapshot base = create ? null : create();
        var original = new CommitFailedException(status == 503, false, "private-original-" + status,
                new IOException("HTTP " + status));
        Throwable reporting = reporter(reporterMode, original);
        AtomicBoolean armed = new AtomicBoolean();
        AtomicInteger calls = new AtomicInteger();
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = reportingEngine(io, armed, reporting);
            Committer delegate = (e, actions, metadata) -> {
                if (calls.incrementAndGet() == 1) {
                    if (create) {
                        create(); // Race after our CREATE builder has prepared its own v0 UUID.
                    } else {
                        try (var rival = txn(base, "c-e")) {
                            report(rival, "c-e", 1);
                            rival.commit();
                        } catch (Exception failure) {
                            throw new RuntimeException(failure);
                        }
                    }
                }
                armed.set(true);
                throw original;
            };
            Throwable failure = Assertions.assertThrows(Throwable.class, () -> {
                if (create) {
                    var builder = TableManager.buildCreateTableTransaction(location, DATA, "test").withCommitter(delegate);
                    DeltaKernelCompat.createTable(engine, location, builder, DataLayoutSpec.noDataLayout(), Map.of(),
                            null, DeltaLakeCatalogType.FILESYSTEM);
                } else {
                    var target = new DeltaKernelCompat.AlterTarget(engine, location, DeltaKernelCompat.tableId(base),
                            () -> withCommitter(latest(), delegate), DeltaLakeCatalogType.FILESYSTEM, false,
                            DeltaKernelCompat.filesystemCommitSource(location));
                    DeltaKernelCompat.updateProperties(target, Map.of("delta.appendOnly", "true"));
                }
            });
            Assertions.assertFalse(failure instanceof TableAlreadyExistsException, failure.toString());
            Assertions.assertEquals(1, calls.get(), "non-conflict errors must not cause DDL retries");
            Assertions.assertTrue(contains(failure, original), "original commit error must survive");
            if (reporting != null) {
                Assertions.assertTrue(contains(failure, reporting), "reporter replacement remains diagnostic evidence");
            }
            assertAcyclic(failure);
            Assertions.assertFalse(failure.getMessage().contains("private-original"), "public message stays sanitized");
        }
    }

    @ParameterizedTest
    @MethodSource("ddlFailures")
    void unknownDdlPreservesCommitAndProbeErrorsDespiteReporting(boolean create, int status, String reporterMode)
            throws Exception {
        Snapshot base = create ? null : create();
        var original = new CommitFailedException(status == 503, false, "original " + status);
        IOException probe = new IOException("Receipt GET 404");
        Throwable reporting = reporter(reporterMode, original);
        AtomicBoolean armed = new AtomicBoolean();
        AtomicInteger calls = new AtomicInteger();
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = reportingEngine(io, armed, reporting);
            Committer delegate = (e, actions, metadata) -> {
                calls.incrementAndGet();
                armed.set(true);
                throw original;
            };
            DeltaLakeCommitReceipt.Source unavailable = (e, v) -> {
                throw probe;
            };
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> {
                if (create) {
                    var builder = TableManager.buildCreateTableTransaction(location, DATA, "test").withCommitter(delegate);
                    DeltaKernelCompat.createTable(engine, location, builder, DataLayoutSpec.noDataLayout(), Map.of(),
                            null, DeltaLakeCatalogType.FILESYSTEM, unavailable);
                } else {
                    var target = new DeltaKernelCompat.AlterTarget(engine, location, DeltaKernelCompat.tableId(base),
                            () -> withCommitter(base, delegate), DeltaLakeCatalogType.FILESYSTEM, false, unavailable);
                    DeltaKernelCompat.updateProperties(target, Map.of("delta.appendOnly", "true"));
                }
            });
            Assertions.assertEquals("08007", ((java.sql.SQLException) failure.getCause()).getSQLState());
            Assertions.assertEquals(1, calls.get());
            Assertions.assertTrue(contains(failure, original), "commit failure must remain reachable by identity");
            Assertions.assertTrue(contains(failure, probe), "probe failure must remain reachable by identity");
            if (reporting != null) {
                Assertions.assertTrue(contains(failure, reporting));
            }
            assertAcyclic(failure);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "conflict", "unknown", "wrapper", "error"})
    void unknownDmlPreservesBothErrorsAndRetainsOutput(String reporterMode) throws Exception {
        runtime.close();
        var original = new CommitFailedException(true, true, "Original conditional PUT failure");
        IOException probe = new IOException("Receipt GET 503");
        Throwable reporting = reporter(reporterMode, original);
        AtomicBoolean armed = new AtomicBoolean();
        runtime = new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                new RecordingConnectorContext(), io -> new DeltaLakeEngine(io) {
                    @Override
                    public JsonHandler getJsonHandler() {
                        return new DefaultJsonHandler(io) {
                            @Override
                            public CloseableIterator<ColumnarBatch> readJsonFiles(CloseableIterator<FileStatus> files,
                                    StructType schema, Optional<Predicate> filter) throws IOException {
                                if (armed.get()) {
                                    throw probe;
                                }
                                return super.readJsonFiles(files, schema, filter);
                            }
                        };
                    }

                    @Override
                    public List<MetricsReporter> getMetricsReporters() {
                        return reporting == null ? List.of() : List.of(report -> {
                            if (armed.get() && report instanceof TransactionReport) {
                                reportFailure(reporting);
                            }
                        });
                    }
                });
        Snapshot base = create();
        Snapshot intercepted = withCommitter(base, (engine, actions, metadata) -> {
            base.getCommitter().commit(engine, actions, metadata);
            armed.set(true);
            throw original;
        });
        try (var tx = txn(intercepted, QUERY)) {
            report(tx, QUERY, 1);
            var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
            Assertions.assertEquals("08007", ((java.sql.SQLException) failure.getCause()).getSQLState());
            Assertions.assertTrue(contains(failure, original));
            Assertions.assertTrue(contains(failure, probe));
            if (reporting != null) {
                Assertions.assertTrue(contains(failure, reporting));
            }
            assertAcyclic(failure);
            Assertions.assertTrue(Files.exists(table.resolve(name(QUERY, 1))));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"rival-id", "missing-id"})
    void ifNotExistsMustNotSwallowANonConflictStorageFailure(String identity) throws Exception {
        Files.createDirectories(warehouse.resolve("db"));
        IOException storageFailure = new IOException("private storage HTTP 503");
        AtomicInteger writes = new AtomicInteger();
        Map<String, String> properties = Map.of("warehouse", warehouse.toString());
        var settings = DeltaLakeCatalogProperties.of(properties);
        try (var cache = org.apache.doris.connector.cache.CatalogMetaCache.unmanaged();
                var catalogRuntime = new DeltaLakeRuntime(settings, new RecordingConnectorContext(),
                        io -> new DeltaLakeEngine(io) {
                            @Override
                            public JsonHandler getJsonHandler() {
                                return new DefaultJsonHandler(io) {
                                    @Override
                                    public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows,
                                            boolean overwrite) throws IOException {
                                        super.writeJsonFileAtomically(path, rows, overwrite);
                                        if (path.endsWith("00000000000000000000.json")) {
                                            writes.incrementAndGet();
                                            var file = warehouse.resolve("db/t/_delta_log/00000000000000000000.json");
                                            rewriteIdentity(file, identity);
                                            throw storageFailure;
                                        }
                                    }
                                };
                            }
                        })) {
            var metadata = new DeltaLakeConnectorMetadata(catalogRuntime, settings,
                    new DeltaLakeSnapshotCache(cache, properties), new DeltaLakeStatisticsCache(cache, properties),
                    new DeltaLakePartitionFreshness(cache, properties), cache);
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("t").ifNotExists(true).build()));
            Assertions.assertTrue(contains(failure, storageFailure), "original storage error remains diagnostic evidence");
            Assertions.assertEquals(1, writes.get());
            Assertions.assertTrue(Files.exists(warehouse.resolve("db/t/_delta_log/00000000000000000000.json")));
            Assertions.assertFalse(failure.getMessage().contains("private storage"));
            assertAcyclic(failure);
        }
    }

    private static Stream<Arguments> externalDdlCompetitors() {
        return Stream.of(false, true).flatMap(create -> Stream.of("no-info", "missing-id", "blank-id")
                .map(identity -> Arguments.of(create, identity)));
    }

    @ParameterizedTest
    @MethodSource("externalDdlCompetitors")
    void externalCommitWithoutTransactionIdentityKeepsNormalDdlConflictHandling(boolean create, String identity)
            throws Exception {
        Snapshot base = create ? null : create();
        AtomicInteger attempts = new AtomicInteger();
        Committer competing = (engine, actions, metadata) -> {
            if (attempts.incrementAndGet() == 1) {
                try {
                    if (create) {
                        create();
                    } else {
                        try (var rival = txn(base, "c-e")) {
                            report(rival, "c-e", 1);
                            rival.commit();
                        }
                    }
                    rewriteIdentity(version(create ? 0 : 1), identity);
                } catch (Exception failure) {
                    throw new RuntimeException(failure);
                }
                throw new CommitFailedException(true, true, "Version occupied by external writer");
            }
            return base.getCommitter().commit(engine, actions, metadata);
        };
        if (create) {
            var builder = TableManager.buildCreateTableTransaction(location, DATA, "test").withCommitter(competing);
            Assertions.assertThrows(TableAlreadyExistsException.class,
                    () -> DeltaKernelCompat.createTable(runtime.engine, location, builder,
                            DataLayoutSpec.noDataLayout(), Map.of(), null, DeltaLakeCatalogType.FILESYSTEM));
            Assertions.assertEquals(1, attempts.get());
            Assertions.assertEquals(0, latest().getVersion());
        } else {
            var target = new DeltaKernelCompat.AlterTarget(runtime.engine, location, DeltaKernelCompat.tableId(base),
                    () -> withCommitter(latest(), competing), DeltaLakeCatalogType.FILESYSTEM, false,
                    DeltaKernelCompat.filesystemCommitSource(location));
            DeltaKernelCompat.updateProperties(target, Map.of("delta.appendOnly", "true"));
            Assertions.assertEquals(2, attempts.get());
            Assertions.assertEquals(2, latest().getVersion());
            Assertions.assertEquals("true", latest().getTableProperties().get("delta.appendOnly"));
        }
    }

    private void rewriteIdentity(Path file, String identity) throws IOException {
        var lines = new java.util.ArrayList<String>();
        for (String line : Files.readAllLines(file)) {
            var row = JSON.readTree(line);
            if (row.has("commitInfo")) {
                if ("no-info".equals(identity)) {
                    continue;
                }
                var info = (com.fasterxml.jackson.databind.node.ObjectNode) row.get("commitInfo");
                switch (identity) {
                    case "missing-id" -> info.remove("txnId");
                    case "blank-id" -> info.put("txnId", "  ");
                    case "rival-id" -> info.put("txnId", "rival");
                    default -> throw new AssertionError(identity);
                }
            }
            lines.add(JSON.writeValueAsString(row));
        }
        Files.write(file, lines);
    }

    private DeltaLakeEngine reportingEngine(DeltaLakeFileIO io, AtomicBoolean armed, Throwable reporting) {
        return new DeltaLakeEngine(io) {
            @Override
            public List<MetricsReporter> getMetricsReporters() {
                return reporting == null ? List.of() : List.of(report -> {
                    if (armed.get() && report instanceof TransactionReport) {
                        reportFailure(reporting);
                    }
                });
            }
        };
    }

    private boolean contains(Throwable root, Throwable target) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        var queue = new java.util.ArrayDeque<Throwable>();
        queue.add(root);
        while (!queue.isEmpty()) {
            Throwable next = queue.remove();
            if (next == target) {
                return true;
            }
            if (!seen.add(next)) {
                continue;
            }
            if (next.getCause() != null) {
                queue.add(next.getCause());
            }
            Collections.addAll(queue, next.getSuppressed());
        }
        return false;
    }

    private void assertAcyclic(Throwable root) {
        visit(root, Collections.newSetFromMap(new IdentityHashMap<>()),
                Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    private void visit(Throwable failure, Set<Throwable> active, Set<Throwable> done) {
        Assertions.assertFalse(active.contains(failure), "exception cause/suppressed graph must be acyclic");
        if (done.contains(failure)) {
            return;
        }
        active.add(failure);
        if (failure.getCause() != null) {
            visit(failure.getCause(), active, done);
        }
        for (Throwable suppressed : failure.getSuppressed()) {
            visit(suppressed, active, done);
        }
        active.remove(failure);
        done.add(failure);
    }
}
