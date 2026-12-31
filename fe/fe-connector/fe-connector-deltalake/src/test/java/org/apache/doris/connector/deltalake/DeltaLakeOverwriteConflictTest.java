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
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.utils.CloseableIterator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeOverwriteConflictTest extends DeltaLakeWriteTestBase {
    private static final String SEED = "e-f";
    private static final String OTHER = "c-e";

    private record OverwriteRequest(ConnectorTableHandle getTableHandle, List<ConnectorColumn> getColumns,
            String getBoundWriteMetadataIdentity, Map<String, String> getStaticPartitionSpec)
            implements ConnectorWriteHandle {
        @Override
        public boolean isOverwrite() {
            return true;
        }
    }

    private Connector selfOverwriteConnector() {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        return new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext());
    }

    private TestingConnectorSession writeSession(DeltaLakeConnectorTransaction tx, String mode) {
        return new TestingConnectorSession(QUERY, Map.of("deltalake_partition_overwrite_mode", mode)) {
            @Override
            public Optional<ConnectorTransaction> getCurrentTransaction() {
                return Optional.of(tx);
            }
        };
    }

    private OverwriteRequest bindOverwrite(Connector connector, ConnectorMetadata metadata,
            TestingConnectorSession session, Map<String, String> partitions) {
        var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
        var writes = connector.getWritePlanProvider();
        return new OverwriteRequest(handle, writes.getWriteColumns(session, handle, Optional.empty()).orElseThrow(),
                writes.getWriteMetadataIdentity(session, handle), partitions);
    }

    private List<ConnectorScanRange> scan(Connector connector, ConnectorMetadata metadata,
            TestingConnectorSession session, ConnectorTableHandle handle, ConnectorMvccSnapshot pin) {
        var pinned = metadata.applySnapshot(session, handle, pin);
        Assertions.assertEquals(pin.getSchemaId(), ((DeltaLakeTableHandle) pinned).getVersion());
        Assertions.assertEquals("id", metadata.getTableSchema(session, handle, pin).getColumns().get(0).getName());
        return connector.getScanPlanProvider(pinned).planScan(session,
                ConnectorScanRequest.builder(pinned, List.copyOf(metadata.getColumnHandles(session, pinned).values()))
                        .build());
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void crossCatalogAndAliasOverwritePreservesExternalAppend(boolean readFirst, boolean alias) throws Exception {
        checkCrossCatalogOverwrite(readFirst, alias, new TestingConnectorSession(QUERY).getStatementScope());
    }

    // The local host integration probe also runs this exact regression with ConnectorStatementScopeImpl.
    void checkCrossCatalogOverwrite(boolean readFirst, boolean alias, ConnectorStatementScope scope) throws Exception {
        try (Connector destination = selfOverwriteConnector();
                Connector source = alias ? destination : new DeltaLakeConnectorProvider().create(
                        Map.of("warehouse", warehouse.toString()), new RecordingConnectorContext() {
                            @Override
                            public long getCatalogId() {
                                return 41;
                            }
                        });
                ConnectorMetadata reads = source.getMetadata(null);
                ConnectorMetadata writes = destination.getMetadata(null);
                var tx = new DeltaLakeConnectorTransaction(1, runtime, QUERY)) {
            Snapshot base = seed();
            if (alias) {
                Files.createSymbolicLink(warehouse.resolve("db/alias"), Path.of("t"));
            }
            var cached = (DeltaLakeTableHandle) reads.getTableHandle(new TestingConnectorSession("warm"),
                    "db", alias ? "alias" : "t").orElseThrow();
            Assertions.assertEquals(1, cached.getVersion());
            try (var external = txn(base, OTHER)) {
                file(external, OTHER, 1, "a");
                external.commit();
            }
            var readSession = sharedSession(alias ? 42 : 41, scope, tx);
            var writeSession = sharedSession(42, scope, tx);
            var readHandle = reads.getTableHandle(readSession, "db", alias ? "alias" : "t").orElseThrow();
            String target = "t";
            ConnectorMvccSnapshot pin = readFirst ? reads.beginQuerySnapshot(readSession, readHandle).orElseThrow()
                    : null;
            var targetHandle = writes.getTableHandle(writeSession, "db", target).orElseThrow();
            var provider = destination.getWritePlanProvider(targetHandle);
            var request = new OverwriteRequest(targetHandle,
                    provider.getWriteColumns(writeSession, targetHandle, Optional.empty()).orElseThrow(),
                    provider.getWriteMetadataIdentity(writeSession, targetHandle), Map.of());
            if (!readFirst) {
                pin = reads.beginQuerySnapshot(readSession, readHandle).orElseThrow();
            }
            var ranges = scan(source, reads, readSession, readHandle, pin);
            provider.planWrite(writeSession, request);
            int sequence = 0;
            for (var range : ranges) {
                file(tx, QUERY, ++sequence, range.getPartitionValues().get("p"));
            }
            if (readFirst) {
                var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
                Assertions.assertTrue(failure.getMessage().contains("self-read"), failure::getMessage);
                Assertions.assertEquals(2, latest().getVersion());
                Assertions.assertEquals(Set.of(name(SEED, 1), name(SEED, 2), name(OTHER, 1)), activeNames());
                Assertions.assertTrue(request.getBoundWriteMetadataIdentity().contains(":1:"));
            } else {
                tx.commit();
                Assertions.assertEquals(3, activeNames().size(), "Cross-catalog overwrite lost B: read v"
                        + pin.getSnapshotId() + ", writer " + request.getBoundWriteMetadataIdentity()
                        + ", removed " + actions(3, "remove").size() + ", active " + activeNames());
                Assertions.assertEquals(2, pin.getSnapshotId());
                Assertions.assertEquals(3, ranges.size());
                Assertions.assertEquals(3, actions(3, "remove").size());
                var refreshed = (DeltaLakeTableHandle) reads.getTableHandle(new TestingConnectorSession("fresh"),
                        "db", alias ? "alias" : "t").orElseThrow();
                Assertions.assertEquals(3, refreshed.getVersion());
            }
        } finally {
            scope.closeAll();
        }
    }

    private TestingConnectorSession sharedSession(long catalogId, ConnectorStatementScope scope,
            DeltaLakeConnectorTransaction tx) {
        return new TestingConnectorSession(QUERY) {
            @Override
            public long getCatalogId() {
                return catalogId;
            }

            @Override
            public ConnectorStatementScope getStatementScope() {
                return scope;
            }

            @Override
            public Optional<ConnectorTransaction> getCurrentTransaction() {
                return Optional.of(tx);
            }
        };
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void selfOverwritePreservesAppendAfterCachedRead(boolean resetScope) throws Exception {
        try (Connector connector = selfOverwriteConnector();
                ConnectorMetadata metadata = connector.getMetadata(null);
                var tx = new DeltaLakeConnectorTransaction(1, runtime, QUERY)) {
            Snapshot base = seed();
            var cached = (DeltaLakeTableHandle) metadata.getTableHandle(new TestingConnectorSession("warm"),
                    "db", "t").orElseThrow();
            Assertions.assertEquals(1, cached.getVersion());
            var external = txn(base, OTHER);
            file(external, OTHER, 1, "a");
            external.commit();

            var session = writeSession(tx, "static");
            var outer = bindOverwrite(connector, metadata, session, Map.of());
            ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(session, outer.getTableHandle()).orElseThrow();
            var request = outer;
            if (resetScope) {
                // The engine retains its outer MVCC pin while replacing the connector statement scope.
                session.getStatementScope().closeAll();
                session = writeSession(tx, "static");
                request = bindOverwrite(connector, metadata, session, Map.of());
                Assertions.assertEquals(outer.getBoundWriteMetadataIdentity(), request.getBoundWriteMetadataIdentity());
            }
            List<ConnectorScanRange> ranges = scan(connector, metadata, session, request.getTableHandle(), pin);
            connector.getWritePlanProvider().planWrite(session, request);
            int sequence = 0;
            for (ConnectorScanRange range : ranges) {
                file(tx, QUERY, ++sequence, range.getPartitionValues().get("p"));
            }
            tx.commit();
            Assertions.assertEquals(3, activeNames().size(), "Self-overwrite lost a committed append, read version "
                    + pin.getSnapshotId() + ", remove count " + actions(3, "remove").size());
            Assertions.assertEquals(2, pin.getSnapshotId());
            Assertions.assertEquals(3, ranges.size());
            Assertions.assertEquals(Set.of(name(SEED, 1), name(SEED, 2), name(OTHER, 1)),
                    ranges.stream().map(range -> new org.apache.hadoop.fs.Path(range.getPath().orElseThrow()).getName())
                            .collect(java.util.stream.Collectors.toSet()));
            Assertions.assertEquals(3, actions(3, "remove").size());
            Assertions.assertTrue(actions(3, "add").stream()
                    .allMatch(add -> add.path("stats").asText().contains("\"numRecords\":1")));
        }
    }

    @ParameterizedTest
    @CsvSource({"WHOLE_TABLE,a", "STATIC_PARTITION,a", "DYNAMIC_PARTITION,a",
            "STATIC_PARTITION,b", "DYNAMIC_PARTITION,b"})
    void readBeforeWriteKeepsItsBaseAndChecksExternalAppends(String mode, String target)
            throws Exception {
        try (Connector connector = selfOverwriteConnector();
                ConnectorMetadata metadata = connector.getMetadata(null);
                var tx = new DeltaLakeConnectorTransaction(1, runtime, QUERY)) {
            Snapshot base = seed();
            var session = writeSession(tx, "DYNAMIC_PARTITION".equals(mode) ? "dynamic" : "static");
            var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
            var pin = metadata.beginQuerySnapshot(session, handle).orElseThrow();
            var external = txn(base, OTHER);
            file(external, OTHER, 1, "a");
            external.commit();
            var request = bindOverwrite(connector, metadata, session,
                    "STATIC_PARTITION".equals(mode) ? Map.of("p", target) : Map.of());
            Assertions.assertTrue(request.getBoundWriteMetadataIdentity().contains(":1:"));
            connector.getWritePlanProvider().planWrite(session, request);
            int sequence = 0;
            for (var range : scan(connector, metadata, session, handle, pin)) {
                String partition = range.getPartitionValues().get("p");
                if ("WHOLE_TABLE".equals(mode) || target.equals(partition)) {
                    file(tx, QUERY, ++sequence, partition);
                }
            }
            var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
            Assertions.assertTrue(failure.getMessage().contains("self-read"), failure::getMessage);
            Assertions.assertEquals(Set.of(name(SEED, 1), name(SEED, 2), name(OTHER, 1)), activeNames());
            Assertions.assertEquals(2, latest().getVersion());
            var refreshed = (DeltaLakeTableHandle) metadata.getTableHandle(new TestingConnectorSession("after"),
                    "db", "t").orElseThrow();
            Assertions.assertEquals(latest().getVersion(), refreshed.getVersion());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitHistoricalSelfOverwriteKeepsItsReadVersionSeparate(boolean readFirst) throws Exception {
        try (Connector connector = selfOverwriteConnector();
                ConnectorMetadata metadata = connector.getMetadata(null);
                var tx = new DeltaLakeConnectorTransaction(1, runtime, QUERY)) {
            Snapshot base = seed();
            var external = txn(base, OTHER);
            file(external, OTHER, 1, "a");
            external.commit();
            var session = writeSession(tx, "static");
            var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
            var spec = ConnectorTimeTravelSpec.snapshotId("1");
            ConnectorMvccSnapshot pin;
            OverwriteRequest request;
            if (readFirst) {
                pin = metadata.resolveTimeTravel(session, handle, spec).orElseThrow();
                request = bindOverwrite(connector, metadata, session, Map.of());
            } else {
                request = bindOverwrite(connector, metadata, session, Map.of());
                pin = metadata.resolveTimeTravel(session, handle, spec).orElseThrow();
            }
            Assertions.assertEquals(1, pin.getSnapshotId());
            Assertions.assertTrue(request.getBoundWriteMetadataIdentity().contains(":2:"));
            List<ConnectorScanRange> ranges = scan(connector, metadata, session, handle, pin);
            Assertions.assertEquals(2, ranges.size());
            connector.getWritePlanProvider().planWrite(session, request);
            int sequence = 0;
            for (var range : ranges) {
                file(tx, QUERY, ++sequence, range.getPartitionValues().get("p"));
            }
            tx.commit();
            Assertions.assertEquals(2, activeNames().size());
            Assertions.assertEquals(3, actions(3, "remove").size());
        }
    }

    private void createTable(StructType schema, List<String> partitions, Map<String, String> properties) {
        DeltaKernelCompat.createTable(runtime.engine, location, schema,
                DataLayoutSpec.partitioned(partitions.stream().map(Column::new).toList()), properties, null);
    }

    private DeltaLakeConnectorTransaction overwrite(Snapshot base, DeltaLakeOverwrite.Mode mode,
            Map<String, String> spec) {
        return txn(base, QUERY, new DeltaLakeOverwrite(mode, spec, ZoneOffset.UTC));
    }

    private String file(DeltaLakeConnectorTransaction tx, String query, int sequence, String p) throws Exception {
        String relative = "p=" + p + "/" + name(query, sequence);
        tx.addCommitData(serialize(data(relative, List.of(p))));
        return relative;
    }

    private Snapshot seed() throws Exception {
        createTable(DATA.add("p", StringType.STRING), List.of("p"), Map.of());
        var writer = txn(latest(), SEED);
        file(writer, SEED, 1, "a");
        file(writer, SEED, 2, "b");
        writer.commit();
        return latest();
    }

    private Map<String, Object> loggedPartition(String query, int sequence, String value) throws Exception {
        var file = data(name(query, sequence), List.of());
        return Map.of("add", Map.of("path", name(query, sequence), "dataChange", true,
                "partitionValues", Collections.singletonMap("p", value), "size", file.getFileSize(),
                "modificationTime", file.getModificationTime(), "stats", "{\"numRecords\":1}"));
    }

    private Snapshot seedEmptyAndNullPartitions(DataType type) throws Exception {
        createTable(DATA.add("p", type), List.of("p"), Map.of());
        // Historical AddFiles can retain an explicit empty string even though new writes normalize it.
        log(1, loggedPartition(SEED, 1, ""), loggedPartition(SEED, 2, null));
        return latest();
    }

    private void reportNullPartition(DeltaLakeConnectorTransaction tx) throws Exception {
        tx.addCommitData(serialize(data("p=__HIVE_DEFAULT_PARTITION__/" + name(QUERY, 1), List.of(""))
                .setPartitionNullMask(List.of(true))));
    }

    private Set<String> activeNames() throws IOException {
        Set<String> names = new HashSet<>();
        try (CloseableIterator<Row> rows = DeltaLakeScanFiles.open(latest(), runtime.engine, false, Optional.empty())) {
            while (rows.hasNext()) {
                String path = DeltaKernelCompat.fileStatus(rows.next()).getPath();
                names.add(new org.apache.hadoop.fs.Path(path).getName());
            }
        }
        return names;
    }

    @ParameterizedTest
    @ValueSource(strings = {"STATIC_PARTITION", "DYNAMIC_PARTITION", "WHOLE_TABLE"})
    void nullOverwritePreservesLoggedEmptyStringUnlessWholeTable(String mode) throws Exception {
        Snapshot base = seedEmptyAndNullPartitions(StringType.STRING);
        var tx = overwrite(base, DeltaLakeOverwrite.Mode.valueOf(mode), Collections.singletonMap("p", null));
        reportNullPartition(tx);
        tx.commit();
        Set<String> removed = new HashSet<>();
        actions(2, "remove").forEach(remove -> removed.add(remove.path("path").asText()));
        if ("WHOLE_TABLE".equals(mode)) {
            Assertions.assertEquals(Set.of(name(SEED, 1), name(SEED, 2)), removed);
            Assertions.assertEquals(Set.of(name(QUERY, 1)), activeNames());
        } else {
            Assertions.assertEquals(Set.of(name(SEED, 2)), removed);
            Assertions.assertEquals(Set.of(name(SEED, 1), name(QUERY, 1)), activeNames());
            try (CloseableIterator<Row> rows = DeltaLakeScanFiles.open(latest(), runtime.engine, false,
                    Optional.empty())) {
                while (rows.hasNext()) {
                    Row row = rows.next();
                    if (DeltaKernelCompat.fileStatus(row).getPath().endsWith(name(SEED, 1))) {
                        Assertions.assertEquals(Map.of("p", ""), DeltaKernelCompat.partitionValues(row));
                    }
                }
            }
        }
        Assertions.assertTrue(actions(2, "add").get(0).path("partitionValues").path("p").isNull());
    }

    @ParameterizedTest
    @ValueSource(strings = {"STATIC_PARTITION", "DYNAMIC_PARTITION", "WHOLE_TABLE"})
    void emptyBinaryWriteTargetsNullButPreservesHistoricalEmptyBinary(String mode) throws Exception {
        Snapshot base = seedEmptyAndNullPartitions(BinaryType.BINARY);
        var tx = overwrite(base, DeltaLakeOverwrite.Mode.valueOf(mode), Map.of("p", ""));
        tx.addCommitData(serialize(data("p=__HIVE_DEFAULT_PARTITION__/" + name(QUERY, 1), List.of(""))
                .setPartitionNullMask(List.of(false))));
        tx.commit();
        Set<String> removed = new HashSet<>();
        actions(2, "remove").forEach(remove -> removed.add(remove.path("path").asText()));
        Assertions.assertEquals("WHOLE_TABLE".equals(mode) ? Set.of(name(SEED, 1), name(SEED, 2))
                : Set.of(name(SEED, 2)), removed);
        Assertions.assertTrue(actions(2, "add").get(0).path("partitionValues").path("p").isNull());
        Assertions.assertEquals(!"WHOLE_TABLE".equals(mode), activeNames().contains(name(SEED, 1)));
    }

    @ParameterizedTest
    @CsvSource({"STATIC_PARTITION,false", "STATIC_PARTITION,true",
            "DYNAMIC_PARTITION,false", "DYNAMIC_PARTITION,true"})
    void nullOverwriteConflictsOnlyWithConcurrentNullPartition(String mode, boolean concurrentNull) throws Exception {
        Snapshot base = seedEmptyAndNullPartitions(StringType.STRING);
        List<Long> versions = new ArrayList<>();
        var tx = overwrite(withCommitter(base, (engine, rows, meta) -> {
            if (versions.isEmpty()) {
                Assertions.assertDoesNotThrow(() -> log(meta.getVersion(),
                        loggedPartition(OTHER, 1, concurrentNull ? null : "")));
            }
            versions.add(meta.getVersion());
            return base.getCommitter().commit(engine, rows, meta);
        }), DeltaLakeOverwrite.Mode.valueOf(mode), Collections.singletonMap("p", null));
        reportNullPartition(tx);
        if (concurrentNull) {
            var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
            Assertions.assertTrue(failure.getMessage().contains("conflicts with OVERWRITE"), failure::getMessage);
            Assertions.assertEquals(List.of(2L), versions);
            Assertions.assertEquals(Set.of(name(SEED, 1), name(SEED, 2), name(OTHER, 1)), activeNames());
            Assertions.assertFalse(Files.exists(table.resolve("p=__HIVE_DEFAULT_PARTITION__/" + name(QUERY, 1))));
        } else {
            tx.commit();
            Assertions.assertEquals(List.of(2L, 3L), versions);
            Assertions.assertEquals(Set.of(name(SEED, 1), name(OTHER, 1), name(QUERY, 1)), activeNames());
            Assertions.assertEquals(name(SEED, 2), actions(3, "remove").get(0).path("path").asText());
            Assertions.assertEquals(1, actions(3, "remove").size());
        }
    }

    @ParameterizedTest
    @CsvSource({"STATIC_PARTITION,date", "DYNAMIC_PARTITION,date",
            "STATIC_PARTITION,integer", "DYNAMIC_PARTITION,integer"})
    void nullOverwriteStillMatchesLoggedEmptyScalarPartition(String mode, String type) throws Exception {
        Snapshot base = seedEmptyAndNullPartitions("date".equals(type) ? DateType.DATE : IntegerType.INTEGER);
        var tx = overwrite(base, DeltaLakeOverwrite.Mode.valueOf(mode), Collections.singletonMap("p", null));
        reportNullPartition(tx);
        tx.commit();
        Set<String> removed = new HashSet<>();
        actions(2, "remove").forEach(remove -> removed.add(remove.path("path").asText()));
        Assertions.assertEquals(Set.of(name(SEED, 1), name(SEED, 2)), removed);
        Assertions.assertEquals(Set.of(name(QUERY, 1)), activeNames());
    }

    @ParameterizedTest
    @ValueSource(strings = {"STATIC_PARTITION", "DYNAMIC_PARTITION"})
    void rebasesAnOverwritePastAnAppendToAnotherPartition(String mode) throws Exception {
        Snapshot base = seed();
        var other = txn(base, OTHER);
        file(other, OTHER, 1, "b");
        List<Long> versions = new ArrayList<>();
        var tx = overwrite(withCommitter(base, (engine, rows, meta) -> {
            if (versions.isEmpty()) {
                other.commit(); // force an actual conditional write collision after the head was loaded
            }
            versions.add(meta.getVersion());
            return base.getCommitter().commit(engine, rows, meta);
        }), DeltaLakeOverwrite.Mode.valueOf(mode), Map.of("p", "a"));
        file(tx, QUERY, 1, "a");
        tx.commit();
        Assertions.assertEquals(List.of(2L, 3L), versions);
        Assertions.assertEquals(Set.of(name(SEED, 2), name(OTHER, 1), name(QUERY, 1)), activeNames());
    }

    @ParameterizedTest
    @CsvSource({"WHOLE_TABLE,a,true", "STATIC_PARTITION,a,true", "DYNAMIC_PARTITION,a,true",
            "STATIC_PARTITION,b,false", "DYNAMIC_PARTITION,b,false"})
    void checksOptimizeEvenWhenBothActionsHaveDataChangeFalse(String mode, String target, boolean conflict)
            throws Exception {
        Snapshot base = seed();
        var tx = overwrite(base, DeltaLakeOverwrite.Mode.valueOf(mode), Map.of("p", target));
        String ours = file(tx, QUERY, 1, target);
        ObjectNode add = (ObjectNode) actions(1, "add").get(0);
        String old = add.path("path").asText();
        String compacted = "p=a/compacted.parquet";
        Files.copy(table.resolve(old), table.resolve(compacted));
        add.put("path", compacted).put("dataChange", false);
        log(2, Map.of("remove", Map.of("path", old, "partitionValues", Map.of("p", "a"),
                "dataChange", false)), Map.of("add", add));
        if (conflict) {
            Assertions.assertThrows(DorisConnectorException.class, tx::commit);
            Assertions.assertEquals(Set.of("compacted.parquet", name(SEED, 2)), activeNames());
            Assertions.assertFalse(Files.exists(table.resolve(ours)));
        } else {
            tx.commit();
            Assertions.assertEquals(Set.of("compacted.parquet", name(QUERY, 1)), activeNames());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"target", "disjoint", "unknown"})
    void resolvesNonExtendedRemovalsAgainstTheAttemptSnapshot(String prior) throws Exception {
        Snapshot base = seed();
        var tx = overwrite(base, DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "a"));
        String ours = file(tx, QUERY, 1, "a");
        String removed = "disjoint".equals(prior) ? "p=b/" + name(SEED, 2) : "p=a/" + name(SEED, 1);
        long next = 2;
        if ("unknown".equals(prior)) {
            removed = "p=b/intermediate.parquet";
            ObjectNode add = (ObjectNode) actions(1, "add").get(1);
            add.put("path", removed);
            log(next++, Map.of("add", add));
        }
        log(next, Map.of("remove", Map.of("path", removed, "dataChange", true)));
        if ("disjoint".equals(prior)) {
            tx.commit();
            Assertions.assertEquals(Set.of(name(QUERY, 1)), activeNames());
        } else {
            Assertions.assertThrows(DorisConnectorException.class, tx::commit);
            Assertions.assertFalse(Files.exists(table.resolve(ours)));
            Assertions.assertEquals(next, latest().getVersion());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"add", "extendedRemove", "protocol", "metaData", "appendOnly", "check"})
    void rejectsOverlappingFilesAndEveryProtocolOrMetadataAction(String change) throws Exception {
        Snapshot base = seed();
        var tx = overwrite(base, DeltaLakeOverwrite.Mode.DYNAMIC_PARTITION, Map.of());
        String ours = file(tx, QUERY, 1, "a");
        if ("add".equals(change)) {
            var other = txn(base, OTHER);
            file(other, OTHER, 1, "a");
            other.commit();
        } else if ("extendedRemove".equals(change)) {
            log(2, Map.of("remove", Map.of("path", "elsewhere.parquet", "dataChange", false,
                    "partitionValues", Map.of("p", "a"))));
        } else if ("check".equals(change)) {
            addRemoteCheck(2, "id > 0");
        } else if ("appendOnly".equals(change)) {
            DeltaKernelCompat.updateProperties(runtime.engine, location, DeltaKernelCompat.tableId(base),
                    Map.of("delta.appendOnly", "true"));
        } else {
            // Even an action that leaves the final fingerprint unchanged must force a fresh statement.
            log(2, Map.of(change, actions(0, change).get(0)));
        }
        Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        Assertions.assertFalse(Files.exists(table.resolve(ours)));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void allowsOnlyFiveDisjointRetries() throws Exception {
        Snapshot base = seed();
        AtomicInteger attempts = new AtomicInteger();
        var tx = overwrite(withCommitter(base, (engine, rows, meta) -> {
            int n = attempts.incrementAndGet();
            var other = txn(latest(), OTHER);
            Assertions.assertDoesNotThrow(() -> file(other, OTHER, n, "b"));
            other.commit();
            return base.getCommitter().commit(engine, rows, meta);
        }), DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "a"));
        String ours = file(tx, QUERY, 1, "a");
        var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        Assertions.assertTrue(failure.getMessage().contains("exhausted 5 retries"), failure::getMessage);
        Assertions.assertEquals(6, attempts.get());
        Assertions.assertEquals(7, latest().getVersion());
        Assertions.assertEquals(8, activeNames().size());
        Assertions.assertFalse(Files.exists(table.resolve(ours)));
    }

    @ParameterizedTest
    @CsvSource({"true,published", "false,published", "true,taken", "false,taken", "true,unknown", "false,unknown"})
    void resolvesAmbiguousAddAndRemoveOnlyCommitsWithoutRetry(boolean newFile, String outcome) throws Exception {
        Snapshot base = seed();
        var rival = txn(base, OTHER);
        file(rival, OTHER, 1, "b");
        AtomicInteger attempts = new AtomicInteger();
        var tx = overwrite(withCommitter(base, (engine, rows, meta) -> {
            attempts.incrementAndGet();
            if ("published".equals(outcome)) {
                base.getCommitter().commit(engine, rows, meta);
            } else if ("taken".equals(outcome)) {
                rival.commit();
            }
            if (newFile) {
                throw unknown(meta.getVersion());
            }
            throw new CommitFailedException(true, false, "response lost", new IOException("injected"));
        }), DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "a"));
        Path oldFile = table.resolve("p=a").resolve(name(SEED, 1));
        Path ourFile = newFile ? table.resolve(file(tx, QUERY, 1, "a")) : null;
        if ("published".equals(outcome)) {
            tx.commit();
            Assertions.assertFalse(activeNames().contains(name(SEED, 1)));
            Assertions.assertEquals(newFile, activeNames().contains(name(QUERY, 1)));
            Assertions.assertTrue(Files.isRegularFile(table.resolve("_delta_log/00000000000000000002.crc")));
        } else {
            var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
            if ("unknown".equals(outcome)) {
                Assertions.assertEquals("08007", ((SQLException) failure.getCause()).getSQLState());
                Assertions.assertTrue(failure.getMessage().startsWith("Delta OVERWRITE commit state is unknown"),
                        failure::getMessage);
            } else {
                Assertions.assertTrue(failure.getMessage().contains("occupied"), failure::getMessage);
            }
        }
        tx.rollback();
        tx.close();
        rival.close();
        Assertions.assertEquals(1, attempts.get());
        Assertions.assertTrue(Files.isRegularFile(oldFile));
        if (newFile) {
            Assertions.assertEquals(!"taken".equals(outcome), Files.exists(ourFile));
        }
    }

    @Test
    void doesNotClaimARivalsIdenticalRemoveAtTheSameMillisecond() throws Exception {
        Snapshot base = seed();
        var tx = overwrite(withCommitter(base, (engine, rows, meta) -> {
            while (rows.hasNext()) {
                Row row = rows.next();
                int index = row.getSchema().indexOf("remove");
                if (!row.isNullAt(index)) {
                    Row remove = row.getStruct(index);
                    long time = remove.getLong(remove.getSchema().indexOf("deletionTimestamp"));
                    Assertions.assertDoesNotThrow(() -> log(meta.getVersion(), Map.of("commitInfo",
                            Map.of("txnId", "other-writer")), Map.of("remove", Map.of("path",
                            remove.getString(remove.getSchema().indexOf("path")), "deletionTimestamp", time,
                            "dataChange", true))));
                    break;
                }
            }
            throw unknown(meta.getVersion());
        }), DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "a"));
        var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        Assertions.assertTrue(failure.getMessage().contains("occupied"), failure::getMessage);
    }

    @Test
    void emptyOverwritesCommitOnlyWhenTheyRemoveMatchingFiles() throws Exception {
        Snapshot base = seed();
        overwrite(base, DeltaLakeOverwrite.Mode.DYNAMIC_PARTITION, Map.of()).commit();
        overwrite(base, DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "missing")).commit();
        Assertions.assertEquals(1, latest().getVersion());
        overwrite(base, DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "a")).commit();
        Assertions.assertEquals(Set.of(name(SEED, 2)), activeNames());
        Assertions.assertTrue(actions(2, "add").isEmpty());
        overwrite(latest(), DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of()).commit();
        Assertions.assertTrue(activeNames().isEmpty());
        overwrite(latest(), DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of()).commit();
        Assertions.assertEquals(3, latest().getVersion());
    }

    @Test
    void mixedCdfOverwritePublishesRealRemovalsAndUpdatesRowTrackingAndChecksum() throws Exception {
        createTable(DATA.add("p", StringType.STRING), List.of("p"), Map.of("delta.enableChangeDataFeed", "true",
                "delta.enableRowTracking", "true", "delta.checkpointInterval", "2"));
        var seed = txn(latest(), SEED);
        String removed = file(seed, SEED, 1, "a");
        String kept = file(seed, SEED, 2, "b");
        seed.commit();
        var tx = overwrite(latest(), DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "a"));
        String added = file(tx, QUERY, 1, "a");
        tx.commit();
        JsonNode old = actions(1, "add").stream().filter(a -> removed.equals(a.path("path").asText()))
                .findFirst().orElseThrow();
        JsonNode remove = actions(2, "remove").get(0);
        JsonNode add = actions(2, "add").get(0);
        Assertions.assertTrue(add.path("dataChange").asBoolean() && remove.path("dataChange").asBoolean());
        Assertions.assertEquals(old.get("baseRowId"), remove.get("baseRowId"));
        Assertions.assertEquals(old.get("defaultRowCommitVersion"), remove.get("defaultRowCommitVersion"));
        Assertions.assertEquals(2, add.path("baseRowId").asLong());
        Assertions.assertEquals(2, add.path("defaultRowCommitVersion").asLong());
        Assertions.assertTrue(actions(2, "cdc").isEmpty());
        JsonNode crc = JSON.readTree(Files.readString(table.resolve("_delta_log/00000000000000000002.crc")));
        Assertions.assertEquals(2, crc.path("numFiles").asLong());
        Assertions.assertEquals(Files.size(table.resolve(kept)) + Files.size(table.resolve(added)),
                crc.path("tableSizeBytes").asLong());
        Assertions.assertEquals(Set.of(name(QUERY, 1), name(SEED, 2)), activeNames());
    }

    @Test
    void rejectsAnActivePathReplayedAsNewOutput() throws Exception {
        Snapshot base = create();
        byte[] fragment = serialize(data(name(QUERY, 1), List.of()));
        var append = txn(base, QUERY);
        append.addCommitData(fragment);
        append.commit();
        var tx = overwrite(latest(), DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of());
        tx.addCommitData(fragment);
        Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        Assertions.assertTrue(Files.isRegularFile(table.resolve(name(QUERY, 1))));
        Assertions.assertEquals(Set.of(name(QUERY, 1)), activeNames());
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void missingInterveningLogCannotAuthorizeRebase(int missing) throws Exception {
        Snapshot base = seed();
        var tx = overwrite(base, DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "a"));
        String ours = file(tx, QUERY, 1, "a");
        for (int i = 2; i <= 4; i++) {
            var other = txn(latest(), OTHER);
            file(other, OTHER, i, "b");
            other.commit();
        }
        latest().writeCheckpoint(runtime.engine);
        Files.delete(version(missing)); // v4 is readable, even when the first attempted log slot has expired.
        Assertions.assertThrows(RuntimeException.class, tx::commit);
        Assertions.assertFalse(Files.exists(version(missing)));
        Assertions.assertEquals(4, latest().getVersion());
        Assertions.assertFalse(Files.exists(table.resolve(ours)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesStructOnlyCheckpointStatsForTheSameActiveAdd(boolean laterAdd) throws Exception {
        createTable(DATA.add("p", StringType.STRING), List.of("p"), Map.of());
        var seed = txn(latest(), SEED);
        file(seed, SEED, 1, "a");
        seed.commit();
        ObjectNode add = (ObjectNode) actions(1, "add").get(0);
        add.remove("stats");
        Map<String, Object> stats = Map.of("numRecords", 1, "tightBounds", false, "minValues", Map.of("id", 7),
                "maxValues", Map.of("id", 17), "nullCount", Map.of("id", 0));
        add.set("stats_parsed", JSON.valueToTree(stats));
        StructType parsed = new StructType().add("numRecords", LongType.LONG).add("minValues", DATA)
                .add("maxValues", DATA).add("nullCount", new StructType().add("id", LongType.LONG))
                .add("tightBounds", BooleanType.BOOLEAN);
        StructType checkpoint = new StructType().add("protocol", Protocol.FULL_SCHEMA)
                .add("metaData", Metadata.FULL_SCHEMA).add("add", AddFile.FULL_SCHEMA.add("stats_parsed", parsed));
        Path source = warehouse.resolve("checkpoint.json");
        Files.writeString(source, Files.readString(version(0)) + JSON.writeValueAsString(Map.of("add", add)) + "\n");
        var status = runtime.engine.getFileSystemClient().getFileStatus(source.toUri().toString());
        try (CloseableIterator<ColumnarBatch> batches = runtime.engine.getJsonHandler().readJsonFiles(
                DeltaKernelCompat.singleLogFile(status), checkpoint, Optional.empty())) {
            runtime.engine.getParquetHandler().writeParquetFileAtomically(
                    location + "/_delta_log/00000000000000000001.checkpoint.parquet",
                    batches.map(batch -> new FilteredColumnarBatch(batch, Optional.empty())));
        }
        Files.writeString(table.resolve("_delta_log/_last_checkpoint"), "{\"version\":1,\"size\":3}");
        ObjectNode evolved = (ObjectNode) actions(0, "metaData").get(0);
        evolved.put("schemaString", new StructType().add("renamed", StringType.STRING)
                .add("p", StringType.STRING).toJson());
        Files.delete(version(0));
        log(2, Map.of("metaData", evolved));
        if (laterAdd) {
            add.remove("stats_parsed");
            log(3, Map.of("add", add));
        }
        Snapshot snapshot = latest();
        overwrite(snapshot, DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of()).commit();
        JsonNode remove = actions(snapshot.getVersion() + 1, "remove").get(0);
        if (laterAdd) {
            Assertions.assertFalse(remove.hasNonNull("stats"));
        } else {
            Assertions.assertEquals(JSON.valueToTree(stats), JSON.readTree(remove.path("stats").asText()));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void typedPartialOverwritePreservesExtendedRemovalAndDeletionVector(String mapping) throws Exception {
        var schema = DATA.add("d", new DecimalType(6, 2)).add("ts", TimestampType.TIMESTAMP)
                .add("wall", TimestampNTZType.TIMESTAMP_NTZ).add("flag", BooleanType.BOOLEAN)
                .add("z", DoubleType.DOUBLE).add("nan", DoubleType.DOUBLE).add("str", StringType.STRING)
                .add("extra", StringType.STRING);
        List<String> parts = schema.fieldNames().subList(1, schema.length());
        createTable(schema, parts, Map.of("delta.columnMapping.mode", mapping, "delta.enableDeletionVectors", "true",
                "delta.enableRowTracking", "true", "delta.enableChangeDataFeed", "true"));
        Map<String, String> spark = new HashMap<>(Map.of("d", "1.50", "ts", "1969-12-31 23:59:59.123456",
                "wall", "2024-01-02 00:00:00.100", "flag", "TRUE", "z", "-0.0", "nan", "NaN", "extra", "x"));
        spark.put("str", null);
        Snapshot base = latest();
        Map<String, String> physical = new HashMap<>();
        spark.forEach((key, value) -> physical.put(DeltaLakePartitionValues.logKey(base.getSchema().get(key),
                !"none".equals(mapping)), value));
        Map<String, Object> add = Map.of("path", "from-spark.parquet", "dataChange", true, "partitionValues", physical,
                "size", 1024, "modificationTime", 200, "stats", "{\"numRecords\":3}", "tags", Map.of("tag", "value"),
                "baseRowId", 12, "defaultRowCommitVersion", 1, "deletionVector", Map.of("storageType", "p",
                        "pathOrInlineDv", table.resolve("dv.bin").toUri().toString(), "sizeInBytes", 8,
                        "cardinality", 1, "offset", 4));
        log(1, Map.of("add", add));
        latest().writeCheckpoint(runtime.engine);
        Map<String, String> typed = new HashMap<>(Map.of("d", "1.5", "ts", "1970-01-01T00:59:59.123456+01:00",
                "wall", "2024-01-02T00:00:00.100000", "flag", "true", "z", "0.0", "nan", "NaN"));
        typed.put("str", null);
        overwrite(latest(), DeltaLakeOverwrite.Mode.STATIC_PARTITION, typed).commit();
        List<JsonNode> removes = actions(2, "remove");
        Assertions.assertEquals(1, removes.size());
        JsonNode remove = removes.get(0);
        Assertions.assertTrue(remove.path("extendedFileMetadata").asBoolean());
        Assertions.assertTrue(remove.path("dataChange").asBoolean());
        for (String key : List.of("path", "size", "tags", "stats", "deletionVector", "partitionValues",
                "baseRowId", "defaultRowCommitVersion")) {
            Assertions.assertEquals(JSON.valueToTree(add.get(key)), remove.get(key), key);
        }
    }
}
