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
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TDeltaLakeCommitData;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.defaults.engine.DefaultFileSystemClient;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.engine.FileSystemClient;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeSelfReadConflictTest extends DeltaLakeWriteTestBase {
    private record Request(ConnectorTableHandle getTableHandle, List<ConnectorColumn> getColumns,
            String getBoundWriteMetadataIdentity, boolean isOverwrite, Map<String, String> getStaticPartitionSpec)
            implements ConnectorWriteHandle {
    }

    private record Pending(TestingConnectorSession session, DeltaLakeConnectorTransaction transaction)
            implements AutoCloseable {
        @Override
        public void close() {
            try {
                transaction.close();
            } finally {
                session.getStatementScope().closeAll();
            }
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

    private TestingConnectorSession session(String query, long id, ConnectorStatementScope scope,
            DeltaLakeConnectorTransaction transaction, String mode) {
        return new TestingConnectorSession(query, Map.of("deltalake_partition_overwrite_mode", mode)) {
            @Override
            public long getCatalogId() {
                return id;
            }

            @Override
            public ConnectorStatementScope getStatementScope() {
                return scope;
            }

            @Override
            public Optional<ConnectorTransaction> getCurrentTransaction() {
                return Optional.ofNullable(transaction);
            }
        };
    }

    private void seedValues(boolean includeB) throws Exception {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        DeltaKernelCompat.createTable(runtime.engine, location, new StructType().add("id", IntegerType.INTEGER)
                .add("p", StringType.STRING), DataLayoutSpec.partitioned(List.of(new Column("p"))), Map.of(), null);
        try (var seed = txn(latest(), "e-f")) {
            value(seed, "e-f", 1, "A", 1);
            if (includeB) {
                value(seed, "e-f", 2, "B", 2);
            }
            seed.commit();
        }
    }

    private Path value(DeltaLakeConnectorTransaction tx, String query, int sequence, String partition, int value)
            throws Exception {
        String relative = "p=" + partition + "/" + name(query, sequence);
        Path file = table.resolve(relative);
        Files.createDirectories(file.getParent());
        var vector = VectorUtils.buildColumnVector(List.of(value), IntegerType.INTEGER);
        var batch = new FilteredColumnarBatch(new DefaultColumnarBatch(1, DATA, new ColumnVector[] {vector}),
                Optional.empty());
        runtime.engine.getParquetHandler().writeParquetFileAtomically(location + "/" + relative,
                Utils.singletonCloseableIterator(batch));
        tx.addCommitData(serialize(new TDeltaLakeCommitData().setFilePath(location + "/" + relative)
                .setFileSize(Files.size(file)).setModificationTime(Files.getLastModifiedTime(file).toMillis())
                .setRowCount(1).setPartitionValues(List.of(partition)).setPartitionNullMask(List.of(false))));
        return file;
    }

    private Pending prepare(Connector connector, String query, String mode, String partition, boolean overwrite)
            throws Exception {
        return prepare(connector, query, mode, partition, overwrite, null);
    }

    private Pending prepare(Connector connector, String query, String mode, String partition, boolean overwrite,
            Snapshot selected) throws Exception {
        var tx = new DeltaLakeConnectorTransaction(1, runtime, query);
        var scope = new TestingConnectorSession(query).getStatementScope();
        var session = session(query, 42, scope, tx, mode);
        try (var metadata = connector.getMetadata(session)) {
            var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
            if (selected != null) {
                DeltaLakeStatementScope.dataSnapshot(session, (DeltaLakeTableHandle) handle, runtime, () -> selected);
            }
            var provider = connector.getWritePlanProvider(handle);
            var request = new Request(handle, provider.getWriteColumns(session, handle, Optional.empty()).orElseThrow(),
                    provider.getWriteMetadataIdentity(session, handle), overwrite,
                    overwrite && "static".equals(mode) ? Map.of("p", partition) : Map.of());
            provider.planWrite(session, request);
        }
        return new Pending(session, tx);
    }

    private Map<String, Integer> rows(Snapshot snapshot, io.delta.kernel.engine.Engine engine) throws Exception {
        Map<String, Integer> values = new TreeMap<>();
        try (var files = DeltaLakeScanFiles.open(snapshot, engine, false, Optional.empty())) {
            while (files.hasNext()) {
                var file = files.next();
                String partition = DeltaKernelCompat.partitionValues(file).get("p");
                try (var batches = engine.getParquetHandler().readParquetFiles(
                        Utils.singletonCloseableIterator(DeltaKernelCompat.fileStatus(file)), DATA, Optional.empty())) {
                    while (batches.hasNext()) {
                        try (var rows = batches.next().getData().getRows()) {
                            while (rows.hasNext()) {
                                Assertions.assertNull(values.put(partition, rows.next().getInt(0)),
                                        "Each partition has exactly one row in this fixture");
                            }
                        }
                    }
                }
            }
        }
        return values;
    }

    private Map<String, Integer> coldRows() throws Exception {
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = DeltaLakeEngine.create(io);
            return rows(TableManager.loadSnapshot(location).build(engine), engine);
        }
    }

    private int read(Connector source, Pending pending, String sourceName, long catalog, String partition)
            throws Exception {
        var session = session(pending.session().getQueryId(), catalog, pending.session().getStatementScope(),
                pending.transaction(), "static");
        try (ConnectorMetadata metadata = source.getMetadata(session)) {
            var handle = metadata.getTableHandle(session, "db", sourceName).orElseThrow();
            var pin = metadata.beginQuerySnapshot(session, handle).orElseThrow();
            var aligned = (DeltaLakeTableHandle) metadata.applySnapshot(session, handle, pin);
            source.getScanPlanProvider(aligned).planScan(session,
                    ConnectorScanRequest.builder(aligned, List.of()).build());
            return rows(aligned.snapshot(runtime), runtime.engine).get(partition);
        }
    }

    private DeltaLakeRuntime endpointRuntime(String endpoint, AtomicInteger resolutions) {
        return new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString(),
                "fs.s3a.endpoint", endpoint)), new RecordingConnectorContext(), io -> new DeltaLakeEngine(io) {
                    @Override
                    public FileSystemClient getFileSystemClient() {
                        return new DefaultFileSystemClient(io) {
                            @Override
                            public String resolvePath(String path) throws IOException {
                                // Only the test transport maps S3 to real local logs/Parquet. Coordinates
                                // still use the original S3 reference and each caller's effective endpoint.
                                if (path.equals("s3://bucket/t")) {
                                    resolutions.incrementAndGet();
                                    return super.resolvePath(location);
                                }
                                return super.resolvePath(path);
                            }
                        };
                    }
                });
    }

    @ParameterizedTest
    @CsvSource({"false,s3.amazonaws.com", "true,s3.amazonaws.com", "false,''", "true,''"})
    void awsEndpointAliasesAlignOverwriteAndItsLiveReadFence(boolean readFirst, String sourceEndpoint)
            throws Exception {
        seedValues(false);
        Snapshot stale = latest(); // Source catalog cache contains only A at v1.
        try (var external = txn(stale, "e-f")) {
            value(external, "e-f", 2, "B", 2);
            external.commit();
        }
        Snapshot current = latest();
        var scope = new TestingConnectorSession(QUERY).getStatementScope();
        var sourceResolutions = new AtomicInteger();
        try (var source = endpointRuntime(sourceEndpoint, sourceResolutions);
                var target = endpointRuntime("s3.us-east-1.amazonaws.com", new AtomicInteger());
                var tx = new DeltaLakeConnectorTransaction(1, runtime, QUERY)) {
            var readSession = session(QUERY, 1, scope, tx, "static");
            var writeSession = session(QUERY, 2, scope, tx, "static");
            var readHandle = new DeltaLakeTableHandle("db", "t",
                    DeltaLakeTableReference.filesystem("s3://bucket/t"), stale);
            var writeHandle = new DeltaLakeTableHandle("db", "t",
                    DeltaLakeTableReference.filesystem("s3://bucket/t"), current);
            Snapshot read = readFirst
                    ? DeltaLakeStatementScope.dataSnapshot(readSession, readHandle, source, () -> stale) : null;
            Snapshot base = DeltaLakeStatementScope.dataSnapshot(writeSession, writeHandle, target, () -> current);
            if (!readFirst) {
                read = DeltaLakeStatementScope.dataSnapshot(readSession, readHandle, source, () -> stale);
            }
            DeltaLakeStatementScope.recordRead(readSession, readHandle.withSnapshot(read), source);
            var fence = DeltaLakeStatementScope.readFence(writeSession, writeHandle, target);
            var overwrite = new DeltaLakeOverwrite(DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of(),
                    java.time.ZoneOffset.UTC);
            tx.beginWrite(base, DeltaLakeWriteSchema.from(base), location, overwrite, null,
                    new DeltaLakeUnityCatalog.WriteStorage(runtime.engine, runtime.fileIO(), Map.of()), fence, () -> { });
            int sequence = 0;
            for (var row : rows(read, source.engine).entrySet()) {
                value(tx, QUERY, ++sequence, row.getKey(), row.getValue());
            }
            DorisConnectorException commitFailure = null;
            try {
                tx.commit();
            } catch (DorisConnectorException failure) {
                commitFailure = failure;
            }
            Assertions.assertEquals(Map.of("A", 1, "B", 2), coldRows(),
                    "Self-overwrite lost B: source v" + read.getVersion() + ", target v" + base.getVersion());
            if (readFirst) {
                Assertions.assertNotNull(commitFailure, "A stale self-read must not rebase");
                Assertions.assertTrue(commitFailure.getMessage().contains("self-read"), commitFailure.getMessage());
                Assertions.assertEquals(1, base.getVersion());
                Assertions.assertEquals(2, latest().getVersion());
            } else {
                Assertions.assertNull(commitFailure);
                Assertions.assertEquals(2, read.getVersion());
                Assertions.assertTrue(sourceResolutions.get() > 0, "Source must use its own engine to align v2");
                Assertions.assertTrue(fence.isSelfRead(base.getVersion()));
            }
        } finally {
            scope.closeAll();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void emptyPartitionDependencySurvivesWithoutSplitEnumeration(boolean restorePin) throws Exception {
        seedValues(false);
        try (Connector connector = connector(42); var metadata = connector.getMetadata(null)) {
            var outer = new TestingConnectorSession("a-b");
            var handle = metadata.getTableHandle(outer, "db", "t").orElseThrow();
            var pin = restorePin ? metadata.beginQuerySnapshot(outer, handle).orElseThrow() : null;
            outer.getStatementScope().closeAll();
            try (Pending pending = prepare(connector, "a-b", "static", "A", true)) {
                Assertions.assertFalse(DeltaLakeStatementScope.readFence(pending.session(),
                        (DeltaLakeTableHandle) handle, runtime).isSelfRead(1), "write binding is not a source read");
                if (!restorePin) {
                    pin = metadata.beginQuerySnapshot(pending.session(), handle).orElseThrow();
                }
                // FE can prune missing B without calling planScan/streamSplits. COUNT(B) is still a dependency.
                var restored = metadata.applySnapshot(pending.session(), handle, pin);
                Assertions.assertSame(restored, metadata.applySnapshot(pending.session(), handle, pin));
                Assertions.assertTrue(DeltaLakeStatementScope.readFence(pending.session(),
                        (DeltaLakeTableHandle) handle, runtime).isSelfRead(1));
                Assertions.assertFalse(coldRows().containsKey("B"));
                value(pending.transaction(), "a-b", 1, "A", 0);
                try (var other = txn(latest(), "e-f")) {
                    value(other, "e-f", 3, "B", 2);
                    other.commit();
                }
                var failure = Assertions.assertThrows(DorisConnectorException.class, pending.transaction()::commit);
                Assertions.assertTrue(failure.getMessage().contains("self-read"), failure::getMessage);
                Assertions.assertEquals(Map.of("A", 1, "B", 2), coldRows());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void selfReadAppendCannotRetryAnExistingOrPublishingCollision(boolean atPublication) throws Exception {
        seedValues(true);
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean compete = new AtomicBoolean(atPublication);
        Snapshot base = latest();
        Snapshot intercepted = withCommitter(base, (engine, actions, commit) -> {
            attempts.incrementAndGet();
            if (compete.compareAndSet(true, false)) {
                try (var other = txn(latest(), "e-f")) {
                    value(other, "e-f", 3, "D", 3);
                    other.commit();
                } catch (Exception failure) {
                    throw new RuntimeException(failure);
                }
            }
            return base.getCommitter().commit(engine, actions, commit);
        });
        try (Connector connector = connector(42);
                Pending pending = prepare(connector, "a-b", "static", "C", false, intercepted)) {
            int fromB = read(connector, pending, "t", 42, "B");
            Path output = value(pending.transaction(), "a-b", 1, "C", fromB);
            if (!atPublication) {
                try (var other = txn(latest(), "e-f")) {
                    value(other, "e-f", 3, "D", 3);
                    other.commit();
                }
            }
            var failure = Assertions.assertThrows(DorisConnectorException.class, pending.transaction()::commit);
            Assertions.assertTrue(failure.getMessage().contains("self-read"), failure::getMessage);
            Assertions.assertEquals(1, attempts.get(), "Kernel must not publish another attempt at v3");
            Assertions.assertEquals(2, latest().getVersion());
            Assertions.assertEquals(Map.of("A", 1, "B", 2, "D", 3), coldRows());
            Assertions.assertFalse(Files.exists(output));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void selfReadAppendPreservesUncertainPublicationSemantics(boolean published) throws Exception {
        seedValues(true);
        Snapshot base = latest();
        Snapshot intercepted = withCommitter(base, (engine, actions, commit) -> {
            if (published) {
                base.getCommitter().commit(engine, actions, commit);
                throw unknown(commit.getVersion());
            }
            throw new io.delta.kernel.commit.CommitFailedException(true, false, "Uncertain storage IO");
        });
        try (Connector connector = connector(42);
                Pending pending = prepare(connector, "a-b", "static", "C", false, intercepted)) {
            int fromB = read(connector, pending, "t", 42, "B");
            Path output = value(pending.transaction(), "a-b", 1, "C", fromB);
            if (published) {
                pending.transaction().commit();
                Assertions.assertEquals(Map.of("A", 1, "B", 2, "C", 2), coldRows());
            } else {
                var failure = Assertions.assertThrows(DorisConnectorException.class, pending.transaction()::commit);
                Throwable cause = failure;
                while (!(cause instanceof java.sql.SQLException) && cause.getCause() != null) {
                    cause = cause.getCause();
                }
                Assertions.assertInstanceOf(java.sql.SQLException.class, cause);
                Assertions.assertEquals("08007", ((java.sql.SQLException) cause).getSQLState());
                Assertions.assertEquals(Map.of("A", 1, "B", 2), coldRows());
            }
            Assertions.assertTrue(Files.exists(output), "uncertain or confirmed-published files must remain");
        }
    }

    @Test
    void nonSelfReadAppendRetainsKernelRetries() throws Exception {
        seedValues(true);
        try (Connector connector = connector(42);
                Pending pending = prepare(connector, "a-b", "static", "C", false)) {
            value(pending.transaction(), "a-b", 1, "C", 4);
            try (var other = txn(latest(), "e-f")) {
                value(other, "e-f", 3, "D", 3);
                other.commit();
            }
            pending.transaction().commit();
            Assertions.assertEquals(Map.of("A", 1, "B", 2, "C", 4, "D", 3), coldRows());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"files", "partitions", "detail", "history", "properties", "count", "noop"})
    void cachedSystemOrMetadataCountReadCannotWriteANewerBase(String kind) throws Exception {
        seedValues(true);
        try (Connector source = connector(41); Connector target = connector(42);
                var metadata = source.getMetadata(null)) {
            var old = metadata.getTableHandle(new TestingConnectorSession("warm"), "db", "t").orElseThrow();
            try (var other = txn(latest(), "e-f")) {
                value(other, "e-f", 3, "D", 3);
                other.commit();
            }
            boolean noop = "noop".equals(kind);
            try (Pending pending = prepare(target, "a-b", "static", "A", !noop)) {
                var session = session("a-b", 41, pending.session().getStatementScope(), pending.transaction(), "static");
                if ("count".equals(kind) || noop) {
                    Assertions.assertTrue(source.getScanPlanProvider(old)
                            .canServeMetadataOnlyCount(session, old, Optional.empty()));
                } else {
                    var handle = metadata.getSysTableHandle(session, old, kind).orElseThrow();
                    source.getScanPlanProvider(handle).planScan(session, ConnectorScanRequest.builder(handle,
                            List.copyOf(metadata.getColumnHandles(session, handle).values())).build());
                }
                Path output = noop ? null : value(pending.transaction(), "a-b", 1, "A", 9);
                var failure = Assertions.assertThrows(DorisConnectorException.class, pending.transaction()::commit);
                Assertions.assertTrue(failure.getMessage().contains("self-read version differs"), failure::getMessage);
                Assertions.assertEquals(Map.of("A", 1, "B", 2, "D", 3), coldRows());
                if (!noop) {
                    Assertions.assertFalse(Files.exists(output));
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void streamingCountAndSysReadsRegisterBeforeConsumption(boolean system) throws Exception {
        seedValues(true);
        try (Connector connector = connector(42);
                Pending pending = prepare(connector, "a-b", "static", "A", true);
                var metadata = connector.getMetadata(pending.session())) {
            var base = metadata.getTableHandle(pending.session(), "db", "t").orElseThrow();
            var handle = system ? metadata.getSysTableHandle(pending.session(), base, "files").orElseThrow() : base;
            var provider = connector.getScanPlanProvider(handle);
            provider.streamingSplitEstimate(pending.session(), handle, Optional.empty(), true);
            try (var source = provider.streamSplits(pending.session(), ConnectorScanRequest.builder(handle,
                    List.copyOf(metadata.getColumnHandles(pending.session(), handle).values())).countPushdown(true)
                    .build())) {
                Assertions.assertTrue(DeltaLakeStatementScope.readFence(pending.session(),
                        (DeltaLakeTableHandle) base, runtime).isSelfRead(1));
            }
            try (var other = txn(latest(), "e-f")) {
                value(other, "e-f", 3, "D", 3);
                other.commit();
            }
            value(pending.transaction(), "a-b", 1, "A", 9);
            Assertions.assertThrows(DorisConnectorException.class, pending.transaction()::commit);
            Assertions.assertEquals(Map.of("A", 1, "B", 2, "D", 3), coldRows());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void selfReadRejectsOptimizeAndCommitInfoOnlyVersions(boolean optimize) throws Exception {
        seedValues(true);
        try (Connector connector = connector(42);
                Pending pending = prepare(connector, "a-b", "static", "A", true)) {
            read(connector, pending, "t", 42, "B");
            Path output = value(pending.transaction(), "a-b", 1, "A", 9);
            if (optimize) {
                var add = (com.fasterxml.jackson.databind.node.ObjectNode) actions(1, "add").get(1);
                String old = add.path("path").asText();
                String compacted = "p=B/compacted.parquet";
                Files.copy(table.resolve(old), table.resolve(compacted));
                add.put("path", compacted).put("dataChange", false);
                log(2, Map.of("remove", Map.of("path", old, "partitionValues", Map.of("p", "B"),
                        "dataChange", false)), Map.of("add", add));
            } else {
                log(2, Map.of("commitInfo", Map.of("operation", "SET TRANSACTION")));
            }
            var failure = Assertions.assertThrows(DorisConnectorException.class, pending.transaction()::commit);
            Assertions.assertTrue(failure.getMessage().contains("self-read"), failure::getMessage);
            Assertions.assertFalse(Files.exists(output));
            Assertions.assertEquals(Map.of("A", 1, "B", 2), coldRows());
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void explicitTimeTravelIsPerReferenceAndDoesNotDisableAnOrdinaryRead(boolean timestamp, boolean mixed)
            throws Exception {
        seedValues(true);
        try (Connector connector = connector(42);
                Pending pending = prepare(connector, "a-b", "static", "A", true);
                var metadata = connector.getMetadata(pending.session())) {
            var handle = metadata.getTableHandle(pending.session(), "db", "t").orElseThrow();
            var spec = timestamp ? ConnectorTimeTravelSpec.timestamp(
                    Long.toString(latest().getTimestamp(runtime.engine)), true) : ConnectorTimeTravelSpec.snapshotId("1");
            var pin = metadata.resolveTimeTravel(pending.session(), handle, spec).orElseThrow();
            var historical = (DeltaLakeTableHandle) metadata.applySnapshot(pending.session(), handle, pin);
            Assertions.assertTrue(historical.isTimeTravel());
            connector.getScanPlanProvider(historical).planScan(pending.session(),
                    ConnectorScanRequest.builder(historical, List.of()).build());
            if (mixed) {
                read(connector, pending, "t", 42, "B");
            }
            try (var other = txn(latest(), "e-f")) {
                value(other, "e-f", 3, "D", 3);
                other.commit();
            }
            value(pending.transaction(), "a-b", 1, "A", 2);
            if (mixed) {
                Assertions.assertThrows(DorisConnectorException.class, pending.transaction()::commit);
                Assertions.assertEquals(Map.of("A", 1, "B", 2, "D", 3), coldRows());
            } else {
                pending.transaction().commit();
                Assertions.assertEquals(Map.of("A", 2, "B", 2, "D", 3), coldRows());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"static,same,false", "static,same,true", "dynamic,same,false", "dynamic,same,true",
            "static,cross,false", "static,cross,true", "dynamic,cross,false", "dynamic,cross,true",
            "static,alias,false", "static,alias,true", "dynamic,alias,false", "dynamic,alias,true"})
    void crossPartitionReadWriteSkewIsRejected(String mode, String topology, boolean reverse) throws Exception {
        seedValues(true);
        if ("alias".equals(topology)) {
            Files.createSymbolicLink(warehouse.resolve("db/alias"), Path.of("t"));
        }
        try (Connector target = connector(42);
                Connector source = "cross".equals(topology) ? connector(41) : target;
                Pending first = prepare(target, "a-b", mode, "A", true);
                Pending second = prepare(target, "c-d", mode, "B", true)) {
            String sourceName = "alias".equals(topology) ? "alias" : "t";
            long catalog = "cross".equals(topology) ? 41 : 42;
            int fromB = read(source, first, sourceName, catalog, "B");
            int fromA = read(source, second, sourceName, catalog, "A");
            Assertions.assertEquals(2, fromB);
            Assertions.assertEquals(1, fromA);
            Path a = value(first.transaction(), "a-b", 1, "A", fromB);
            Path b = value(second.transaction(), "c-d", 1, "B", fromA);
            (reverse ? second : first).transaction().commit();
            DorisConnectorException failure = null;
            try {
                (reverse ? first : second).transaction().commit();
            } catch (DorisConnectorException expected) {
                failure = expected;
            }
            Map<String, Integer> actual = coldRows();
            Assertions.assertEquals(reverse ? Map.of("A", 1, "B", 1) : Map.of("A", 2, "B", 2), actual,
                    "Write skew: both source reads used v1; secondCommitted=" + (failure == null) + ", cold=" + actual);
            Assertions.assertNotNull(failure, "The second self-reading write must fail");
            Assertions.assertTrue(failure.getMessage().contains("self-read"), failure::getMessage);
            Assertions.assertFalse(Files.exists(reverse ? a : b), "rejected output must be cleaned");
        }
    }
}
