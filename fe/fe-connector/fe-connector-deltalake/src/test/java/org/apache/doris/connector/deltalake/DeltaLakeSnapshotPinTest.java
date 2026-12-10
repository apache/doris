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

import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

class DeltaLakeSnapshotPinTest {
    @TempDir
    Path table;

    private final Engine engine = DefaultEngine.create(new Configuration());

    @Test
    void readModeCopiesDoNotMutateCachedHandlesAndSurviveSerialization() throws Exception {
        commit(0, "id", new StructType().add("id", LongType.LONG));
        Snapshot snapshot = TableManager.loadSnapshot(table.toString()).build(engine);
        var ordinary = new DeltaLakeTableHandle("db", "table", snapshot);
        var historical = ordinary.withTimeTravel(true);
        Assertions.assertSame(ordinary, ordinary.withTimeTravel(false));
        Assertions.assertSame(historical, historical.withTimeTravel(true));
        var range = new DeltaLakeCdfRange(0, 0, 0);
        var changes = historical.withCdf(range);
        Assertions.assertSame(changes, changes.withCdf(new DeltaLakeCdfRange(0, 0, 0)));
        Assertions.assertNotSame(changes, changes.withCdf(new DeltaLakeCdfRange(1, 0, 0)));
        Assertions.assertEquals(range, changes.cdf());
        Assertions.assertFalse(ordinary.isTimeTravel());
        Assertions.assertTrue(historical.isTimeTravel());
        Assertions.assertTrue(historical.withoutSnapshot().isTimeTravel());
        Assertions.assertTrue(historical.withSnapshot(snapshot).isTimeTravel());
        Assertions.assertTrue(historical.asSystemTable(DeltaLakeTableKind.FILES).isTimeTravel());
        Assertions.assertTrue(historical.withCdf(new DeltaLakeCdfRange(0, 0, 0)).isTimeTravel());
        Assertions.assertTrue(roundTrip(historical).isTimeTravel());
        Assertions.assertFalse(historical.withTimeTravel(false).isTimeTravel());
        Assertions.assertTrue(historical.isTimeTravel());
    }

    @Test
    void alignedHandleReusesSnapshotAndReferenceWithoutChangingTheOriginalPin() throws Exception {
        var schema = new StructType().add("id", LongType.LONG);
        commit(0, "original", schema);
        Snapshot first = TableManager.loadSnapshot(table.toString()).build(engine);
        var original = new DeltaLakeTableHandle("db", "table", first);
        commit(1, "original", schema);
        Snapshot latest = TableManager.loadSnapshot(table.toString()).build(engine);
        var aligned = original.withSnapshot(latest);
        Assertions.assertSame(original.reference(), aligned.reference());
        Assertions.assertSame(latest, aligned.snapshot(engine, null));
        Assertions.assertEquals(1, aligned.getVersion());
        Assertions.assertEquals(0, original.getVersion());
        Assertions.assertSame(first, original.snapshot(engine, null));
        Assertions.assertEquals(1, roundTrip(aligned).snapshot(engine, null).getVersion());
        commit(2, "replacement", schema);
        Snapshot replacement = TableManager.loadSnapshot(table.toString()).build(engine);
        Assertions.assertThrows(DorisConnectorException.class, () -> original.withSnapshot(replacement));
    }

    @Test
    void retentionUsesLatestMetadataAndIncludesTheCutoffMillisecond() throws Exception {
        long committed = 1_000_000L;
        StructType schema = new StructType().add("id", LongType.LONG);
        Map<String, Object> protocol = Map.of("minReaderVersion", 1, "minWriterVersion", 2);
        DeltaLakeTestTables.commit(table, 0, "id", schema, List.of(), protocol, Map.of(), null, committed);
        Snapshot old = TableManager.loadSnapshot(table.toString()).build(engine);
        Assertions.assertEquals(Duration.ofDays(7).toMillis(),
                DeltaKernelCompat.deletedFileRetentionMillis(old.getTableProperties()));
        DeltaLakeTestTables.commit(table, 1, "id", schema, List.of(), protocol,
                Map.of("delta.deletedFileRetentionDuration", "interval 2 seconds"), null, committed + 100);
        Snapshot latest = TableManager.loadSnapshot(table.toString()).build(engine);
        DeltaLakeTimeTravel.checkRetention(engine, latest, old, committed + 2000);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeTimeTravel.checkRetention(engine, latest, old, committed + 2001));
        DeltaLakeTimeTravel.checkRetention(engine, latest, latest, committed + 10_000);
    }

    @Test
    void retainsSchemaAndVersionAcrossNewCommitsAndSerialization() throws Exception {
        StructType original = new StructType().add("ID", LongType.LONG, true);
        commit(0, "original", original);
        Snapshot first = TableManager.loadSnapshot(table.toString()).build(engine);
        DeltaLakeTableHandle handle = new DeltaLakeTableHandle("db", "table", first);
        commit(1, "original", original.add("ADDED", StringType.STRING, true));
        Snapshot latest = TableManager.loadSnapshot(table.toString()).build(engine);
        Assertions.assertEquals(1, latest.getVersion());
        Assertions.assertEquals(2, latest.getSchema().length());
        Assertions.assertSame(first, handle.snapshot(engine, null));

        DeltaLakeTableHandle restored = roundTrip(handle);
        DeltaLakeTableHandle view = roundTrip(handle.asSystemTable(DeltaLakeTableKind.HISTORY).withoutSnapshot());
        Assertions.assertEquals(DeltaLakeTableKind.HISTORY, view.kind());
        Assertions.assertEquals(handle.getVersion(), view.snapshot(engine, null).getVersion());
        Assertions.assertEquals(0, restored.snapshot(engine, null).getVersion());
        Assertions.assertEquals(1, restored.snapshot(engine, null).getSchema().length());
        DeltaLakeCatalogProperties properties =
                DeltaLakeCatalogProperties.of(Collections.singletonMap("warehouse", table.toString()));
        ConnectorTableSchema schema = DeltaLakeSchemaBuilder.build("table", restored.snapshot(engine, null),
                properties);
        Assertions.assertEquals("ID", schema.getColumns().get(0).getName());
        Assertions.assertEquals("BIGINT", schema.getColumns().get(0).getType().getTypeName());
        Assertions.assertEquals(first.getPath(), restored.getPath());
    }

    @Test
    void historicalReplacePinSurvivesSerializationAndRejectsReusedVersions() throws Exception {
        var schema = new StructType().add("id", LongType.LONG);
        long time = System.currentTimeMillis() - 10_000;
        var protocol = Map.<String, Object>of("minReaderVersion", 1, "minWriterVersion", 2);
        DeltaLakeTestTables.commit(table, 0, "old", schema, List.of(), protocol, Map.of(), null, time);
        DeltaLakeTestTables.commit(table, 1, "current", schema, List.of(), protocol, Map.of(), null, time + 1000);
        var properties = DeltaLakeCatalogProperties.of(Map.of("warehouse", table.getParent().toString()));
        try (var runtime = new DeltaLakeRuntime(properties, new RecordingConnectorContext())) {
            var owner = new DeltaLakeTableHandle("db", "table",
                    TableManager.loadSnapshot(table.toString()).build(engine));
            var old = owner.timeTravel(runtime, ConnectorTimeTravelSpec.Kind.SNAPSHOT_ID, 0);
            var atTime = owner.timeTravel(runtime, ConnectorTimeTravelSpec.Kind.TIMESTAMP, time);
            Assertions.assertEquals(0, atTime.getVersion());
            var detached = roundTrip(old.asSystemTable(DeltaLakeTableKind.DETAIL).withoutSnapshot());
            Assertions.assertEquals("current", detached.getTableId());
            Assertions.assertEquals("old", detached.getSnapshotTableId());
            Assertions.assertEquals("old", DeltaKernelCompat.tableId(detached.snapshot(runtime)));
            Assertions.assertEquals("old", atTime.getSnapshotTableId());

            // Check the pinned generation even if the source identity at v1 still matches.
            commit(0, "alien", schema);
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> detached.snapshot(runtime)).getMessage().contains("recreated during the statement"));
            Files.move(table.resolve("_delta_log"), table.resolve("_replaced_log"));
            commit(0, "recreated", schema);
            commit(1, "recreated", schema);
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> owner.atVersion(runtime, 0)).getMessage().contains("recreated during the statement"));
        }
    }

    @Test
    void detectsDirectoryRecreationBetweenLatestAndHistoricalSnapshotLoads() throws Exception {
        StructType schema = new StructType().add("id", LongType.LONG);
        commit(0, "old", schema);
        commit(1, "current", schema);
        var properties = DeltaLakeCatalogProperties.of(Map.of("warehouse", table.getParent().toString()));
        try (var runtime = new DeltaLakeRuntime(properties, new RecordingConnectorContext(),
                io -> new RecreatingEngine(io, schema))) {
            RecreatingEngine observer = (RecreatingEngine) runtime.engine;
            // Latest has its own metadata at v1. The first read of v0 swaps the directory after that fence.
            var owner = new DeltaLakeTableHandle("db", "table",
                    TableManager.loadSnapshot(table.toString()).build(engine));
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> owner.timeTravel(runtime, ConnectorTimeTravelSpec.Kind.SNAPSHOT_ID, 0));
            Assertions.assertTrue(observer.replaced.get());
            Assertions.assertTrue(observer.latestCheckedAfterSwap.get());
            Assertions.assertTrue(error.getMessage().contains("recreated during the statement"), error.getMessage());
        }
    }

    private class RecreatingEngine extends DefaultEngine {
        private final DeltaLakeFileIO io;
        private final StructType schema;
        private final AtomicBoolean replaced = new AtomicBoolean();
        private final AtomicBoolean latestCheckedAfterSwap = new AtomicBoolean();

        RecreatingEngine(DeltaLakeFileIO io, StructType schema) {
            super(io);
            this.io = io;
            this.schema = schema;
        }

        @Override
        public JsonHandler getJsonHandler() {
            return new DefaultJsonHandler(io) {
                @Override
                public CloseableIterator<ColumnarBatch> readJsonFiles(CloseableIterator<FileStatus> files,
                        StructType projection, Optional<Predicate> predicate) throws IOException {
                    return super.readJsonFiles(files.map(RecreatingEngine.this::beforeRead), projection, predicate);
                }
            };
        }

        private FileStatus beforeRead(FileStatus file) {
            if (file.getPath().endsWith("/00000000000000000000.json") && replaced.compareAndSet(false, true)) {
                try {
                    Files.move(table.resolve("_delta_log"), table.resolve("_old_log"));
                    DeltaLakeTestTables.commit(table, 0, "recreated", schema);
                    DeltaLakeTestTables.commit(table, 1, "recreated", schema);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            } else if (replaced.get() && file.getPath().endsWith("/00000000000000000001.json")) {
                latestCheckedAfterSwap.set(true);
            }
            return file;
        }
    }

    @Test
    void deserializedHandleRejectsRecreationAtSamePathAndVersion() throws Exception {
        commit(0, "original", new StructType().add("id", LongType.LONG));
        DeltaLakeTableHandle handle = roundTrip(new DeltaLakeTableHandle("db", "table",
                TableManager.loadSnapshot(table.toString()).build(engine)));
        commit(0, "replacement", new StructType().add("id", LongType.LONG));
        Assertions.assertThrows(DorisConnectorException.class, () -> handle.snapshot(engine, null));
    }

    private void commit(long version, String id, StructType schema) throws Exception {
        DeltaLakeTestTables.commit(table, version, id, schema);
    }

    private DeltaLakeTableHandle roundTrip(DeltaLakeTableHandle handle) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(handle);
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (DeltaLakeTableHandle) in.readObject();
        }
    }
}
