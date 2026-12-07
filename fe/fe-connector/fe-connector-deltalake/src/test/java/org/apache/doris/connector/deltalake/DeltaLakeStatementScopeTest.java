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

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeStatementScopeTest extends DeltaLakeWriteTestBase {
    private TestingConnectorSession session(String query, long catalog, ConnectorStatementScope scope) {
        return new TestingConnectorSession(query) {
            @Override
            public long getCatalogId() {
                return catalog;
            }

            @Override
            public ConnectorStatementScope getStatementScope() {
                return scope;
            }
        };
    }

    private void append() throws Exception {
        append(1);
    }

    private void append(int sequence) throws Exception {
        try (var tx = txn(latest(), "c-e")) {
            report(tx, "c-e", sequence);
            tx.commit();
        }
    }

    @Test
    void readFenceIsLivePerPhysicalTableAndPreservesEveryObservedVersion() throws Exception {
        Snapshot old = create();
        var handle = new DeltaLakeTableHandle("db", "t", old);
        var scope = new TestingConnectorSession(QUERY).getStatementScope();
        try {
            var writer = session(QUERY, 1, scope);
            var reader = session(QUERY, 2, scope);
            var fence = DeltaLakeStatementScope.readFence(writer, handle, runtime);
            Assertions.assertFalse(fence.isSelfRead(0));
            DeltaLakeStatementScope.recordRead(reader, handle.withTimeTravel(true), runtime);
            Assertions.assertFalse(fence.isSelfRead(0), "historical read at the same version is exempt");
            DeltaLakeStatementScope.recordRead(reader, handle.asSystemTable(DeltaLakeTableKind.FILES), runtime);
            Assertions.assertTrue(fence.isSelfRead(0));
            DeltaLakeStatementScope.recordRead(reader, handle.withTimeTravel(true), runtime);
            Assertions.assertTrue(fence.isSelfRead(0), "TT must not erase an existing ordinary dependency");
            append();
            var newer = new DeltaLakeTableHandle("db", "t", latest());
            DeltaLakeStatementScope.recordRead(reader, newer, runtime);
            Assertions.assertThrows(DorisConnectorException.class, () -> fence.isSelfRead(0));
            Assertions.assertThrows(DorisConnectorException.class, () -> fence.isSelfRead(1));
            Assertions.assertFalse(DeltaLakeStatementScope.readFence(session("next-query", 1, scope), handle, runtime)
                    .isSelfRead(0));
        } finally {
            scope.closeAll();
        }
    }

    @Test
    void coordinatesAreSharedButSnapshotsUseEachCallersEngineAndRegistration() throws Exception {
        Snapshot old = create();
        append();
        Snapshot current = latest();
        var scope = new TestingConnectorSession(QUERY).getStatementScope();
        AtomicInteger reads = new AtomicInteger();
        try (var caller = countingRuntime(reads, new AtomicBoolean())) {
            var ownerHandle = new DeltaLakeTableHandle("db", "t", current);
            var owner = session(QUERY, 1, scope);
            Snapshot first = DeltaLakeStatementScope.dataSnapshot(owner, ownerHandle, runtime, () -> current);
            var reference = new DeltaLakeTableReference(location, "caller-registration", false);
            var callerHandle = new DeltaLakeTableHandle("db", "t", reference, old);
            var other = session(QUERY, 2, scope);
            Snapshot loaded = DeltaLakeStatementScope.dataSnapshot(other, callerHandle, caller,
                    () -> {
                        throw new AssertionError("The physical coordinate was already selected");
                    });
            Assertions.assertEquals(1, loaded.getVersion());
            Assertions.assertNotSame(first, loaded);
            Assertions.assertTrue(reads.get() > 0, "the caller's engine must read the selected version");
            int count = reads.get();
            Assertions.assertSame(loaded, DeltaLakeStatementScope.dataSnapshot(other, callerHandle, caller,
                    () -> {
                        throw new AssertionError("Local snapshot must be reused");
                    }));
            Assertions.assertEquals(count, reads.get());
            var aliasHandle = new DeltaLakeTableHandle("db", "alias",
                    new DeltaLakeTableReference(location, "other-registration", false), old);
            Snapshot alias = DeltaLakeStatementScope.dataSnapshot(other, aliasHandle, caller, () -> old);
            Assertions.assertNotSame(loaded, alias);
            Assertions.assertTrue(reads.get() > count, "another alias/registration must load its own snapshot");
        } finally {
            scope.closeAll();
        }
    }

    @Test
    void failedCallerLoadCannotBorrowAnotherCatalogsSnapshotOrFallBackToLatest() throws Exception {
        Snapshot old = create();
        append();
        Snapshot current = latest();
        var scope = new TestingConnectorSession(QUERY).getStatementScope();
        AtomicInteger reads = new AtomicInteger();
        AtomicBoolean denied = new AtomicBoolean(true);
        try (var caller = countingRuntime(reads, denied)) {
            var ownerHandle = new DeltaLakeTableHandle("db", "t", current);
            DeltaLakeStatementScope.dataSnapshot(session(QUERY, 1, scope), ownerHandle, runtime, () -> current);
            var handle = new DeltaLakeTableHandle("db", "t", old);
            var other = session(QUERY, 2, scope);
            Assertions.assertThrows(RuntimeException.class,
                    () -> DeltaLakeStatementScope.dataSnapshot(other, handle, caller, () -> old));
            Assertions.assertTrue(reads.get() > 0);
            denied.set(false);
            Snapshot admitted = DeltaLakeStatementScope.dataSnapshot(other, handle, caller, () -> old);
            Assertions.assertEquals(1, admitted.getVersion());
            Assertions.assertNotSame(current, admitted);
            // A filesystem reference must still reject a catalog-managed reader feature.
            var managed = new DeltaLakeTableHandle("db", "managed",
                    new DeltaLakeTableReference(location, "uc-registration", true), old);
            Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> DeltaLakeStatementScope.dataSnapshot(other, managed, caller, () -> old));
        } finally {
            scope.closeAll();
        }
    }

    @Test
    void concurrentCatalogsChooseOneCoordinateWithoutSharingKernelObjects() throws Exception {
        Snapshot old = create();
        append();
        Snapshot current = latest();
        var scope = new TestingConnectorSession(QUERY).getStatementScope();
        AtomicInteger selections = new AtomicInteger();
        try (var caller = countingRuntime(new AtomicInteger(), new AtomicBoolean())) {
            var executor = Executors.newFixedThreadPool(2);
            var barrier = new CyclicBarrier(2);
            try {
                var first = executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return DeltaLakeStatementScope.dataSnapshot(session(QUERY, 1, scope),
                            new DeltaLakeTableHandle("db", "t", old), runtime, () -> {
                                selections.incrementAndGet();
                                return old;
                            });
                });
                var second = executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return DeltaLakeStatementScope.dataSnapshot(session(QUERY, 2, scope),
                            new DeltaLakeTableHandle("db", "t", current), caller, () -> {
                                selections.incrementAndGet();
                                return current;
                            });
                });
                Snapshot left = first.get(10, TimeUnit.SECONDS);
                Snapshot right = second.get(10, TimeUnit.SECONDS);
                Assertions.assertEquals(left.getVersion(), right.getVersion());
                Assertions.assertNotSame(left, right);
                Assertions.assertEquals(1, selections.get());
            } finally {
                executor.shutdownNow();
                scope.closeAll();
            }
        }
    }

    @Test
    void copiedUuidAtAnotherPathAndAnotherQueryKeepIndependentCoordinates() throws Exception {
        Snapshot old = create();
        var backup = warehouse.resolve("backup");
        Files.createDirectories(backup.resolve("_delta_log"));
        Files.copy(version(0), backup.resolve("_delta_log/00000000000000000000.json"));
        append();
        Snapshot current = latest();
        Snapshot copied = TableManager.loadSnapshot(backup.toString()).build(runtime.engine);
        Assertions.assertEquals(DeltaKernelCompat.tableId(old), DeltaKernelCompat.tableId(copied));
        var scope = new TestingConnectorSession(QUERY).getStatementScope();
        try {
            var session = session(QUERY, 1, scope);
            var handle = new DeltaLakeTableHandle("db", "t", current);
            Assertions.assertSame(current, DeltaLakeStatementScope.dataSnapshot(session, handle, runtime, () -> current));
            var other = new DeltaLakeTableHandle("db", "backup", copied);
            Assertions.assertSame(copied, DeltaLakeStatementScope.dataSnapshot(session, other, runtime, () -> copied));
            var oldHandle = new DeltaLakeTableHandle("db", "t", old);
            Assertions.assertSame(old, DeltaLakeStatementScope.dataSnapshot(session("next-query", 1, scope),
                    oldHandle, runtime, () -> old));
        } finally {
            scope.closeAll();
        }
    }

    @Test
    void rebuiltUuidFailsClosedAndInvalidatesTheStaleReadCache() throws Exception {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        create();
        var scope = new TestingConnectorSession(QUERY).getStatementScope();
        try (Connector source = connector(1); Connector target = connector(2);
                ConnectorMetadata reads = source.getMetadata(null); ConnectorMetadata writes = target.getMetadata(null)) {
            var stale = (DeltaLakeTableHandle) reads.getTableHandle(new TestingConnectorSession("warm"),
                    "db", "t").orElseThrow();
            Files.move(table.resolve("_delta_log"), table.resolve("_old_log"));
            DeltaLakeTestTables.commit(table, 0, "replacement", DATA);
            var targetSession = session(QUERY, 2, scope);
            var replacement = writes.getTableHandle(targetSession, "db", "t").orElseThrow();
            writes.beginQuerySnapshot(targetSession, replacement).orElseThrow();
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> reads.beginQuerySnapshot(session(QUERY, 1, scope), stale));
            var refreshed = (DeltaLakeTableHandle) reads.getTableHandle(new TestingConnectorSession("fresh"),
                    "db", "t").orElseThrow();
            Assertions.assertEquals("replacement", refreshed.getTableId());
        } finally {
            scope.closeAll();
        }
    }

    @Test
    void crossCatalogJoinAlignsSchemaAndScansWithoutTimeTravelPollution() throws Exception {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        create();
        var scope = new TestingConnectorSession(QUERY).getStatementScope();
        try (Connector source = connector(1); Connector target = connector(2);
                ConnectorMetadata reads = source.getMetadata(null); ConnectorMetadata other = target.getMetadata(null)) {
            append();
            var stale = reads.getTableHandle(new TestingConnectorSession("warm"), "db", "t").orElseThrow();
            append(2);
            var beforeAlter = other.getTableHandle(new TestingConnectorSession("alter"), "db", "t").orElseThrow();
            other.addColumn(null, beforeAlter, new ConnectorColumn("added", ConnectorType.of("INT"),
                    null, true, null), null);
            var left = session(QUERY, 1, scope);
            var right = session(QUERY, 2, scope);
            var fresh = other.getTableHandle(right, "db", "t").orElseThrow();
            var historical = reads.resolveTimeTravel(left, stale, ConnectorTimeTravelSpec.snapshotId("1")).orElseThrow();
            Assertions.assertEquals(1, historical.getSnapshotId());
            var rightPin = other.beginQuerySnapshot(right, fresh).orElseThrow();
            var leftPin = reads.beginQuerySnapshot(left, stale).orElseThrow();
            Assertions.assertEquals(3, leftPin.getSnapshotId());
            Assertions.assertEquals(rightPin.getSnapshotId(), leftPin.getSnapshotId());
            Assertions.assertEquals(List.of("id", "added"), reads.getTableSchema(left, stale, leftPin).getColumns()
                    .stream().map(ConnectorColumn::getName).toList());
            Assertions.assertEquals(2, other.getTableSchema(right, fresh, rightPin).getColumns().size());
            Assertions.assertEquals(1, reads.getTableSchema(left, stale, historical).getColumns().size());
            var aligned = reads.applySnapshot(left, stale, leftPin);
            var ranges = source.getScanPlanProvider(aligned).planScan(left,
                    ConnectorScanRequest.builder(aligned, List.of()).build());
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertEquals(1, reads.resolveTimeTravel(left, stale,
                    ConnectorTimeTravelSpec.snapshotId("1")).orElseThrow().getSnapshotId());
            var refreshed = (DeltaLakeTableHandle) reads.getTableHandle(new TestingConnectorSession("fresh"),
                    "db", "t").orElseThrow();
            Assertions.assertEquals(3, refreshed.getVersion());
        } finally {
            scope.closeAll();
        }
    }

    private Connector connector(long id) {
        return new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext() {
                    @Override
                    public long getCatalogId() {
                        return id;
                    }
                });
    }

    private DeltaLakeRuntime countingRuntime(AtomicInteger reads, AtomicBoolean denied) {
        return new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                new RecordingConnectorContext(), io -> new DeltaLakeEngine(io) {
                    @Override
                    public JsonHandler getJsonHandler() {
                        return new DefaultJsonHandler(io) {
                            @Override
                            public CloseableIterator<ColumnarBatch> readJsonFiles(CloseableIterator<FileStatus> files,
                                    StructType schema, Optional<Predicate> predicate) throws IOException {
                                reads.incrementAndGet();
                                if (denied.get()) {
                                    throw new IOException("Caller storage access denied");
                                }
                                return super.readJsonFiles(files, schema, predicate);
                            }
                        };
                    }
                });
    }
}
