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
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;

import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.MetricsReporter;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

class DeltaLakeCtasRollbackTest {
    @TempDir
    Path warehouse;

    private Connector connector;
    private Path table;

    private record Request(ConnectorTableHandle getTableHandle, List<ConnectorColumn> getColumns,
            String getBoundWriteMetadataIdentity) implements ConnectorWriteHandle {
        @Override
        public boolean isOverwrite() {
            return false;
        }

        @Override
        public Map<String, String> getStaticPartitionSpec() {
            return Map.of();
        }
    }

    @BeforeEach
    void setup() throws Exception {
        table = Files.createDirectories(warehouse.resolve("db")).resolve("table");
        connector = new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext());
    }

    @AfterEach
    void close() throws Exception {
        connector.close();
    }

    private ConnectorTableHandle create(String queryId) throws Exception {
        var session = new TestingConnectorSession(queryId);
        try (ConnectorMetadata metadata = connector.getMetadata(session)) {
            metadata.createTable(session, DeltaLakeDdlTest.table("table").build());
            return metadata.getTableHandleForDdl(session, "db", "table").orElseThrow();
        }
    }

    private void rollback(ConnectorTableHandle created) throws Exception {
        var session = new TestingConnectorSession("cleanup");
        try (ConnectorMetadata metadata = connector.getMetadata(session)) {
            metadata.dropTable(session, created);
        }
    }

    static final class GuardedFileIO extends DeltaLakeFileIO {
        boolean armed;
        int calls;

        GuardedFileIO() {
            super(new Configuration(), new RecordingConnectorContext());
        }

        @Override
        org.apache.hadoop.fs.FileSystem fileSystem(org.apache.hadoop.fs.Path path) throws IOException {
            calls++;
            if (armed) {
                throw new AssertionError("Rollback touched storage: " + path);
            }
            return super.fileSystem(path);
        }
    }

    static void publishRival(Path table, Path prepared) throws IOException {
        Path destination = table.resolve("other.parquet");
        Files.move(prepared, destination, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        var add = Map.of("add", Map.of("path", "other.parquet", "partitionValues", Map.of(),
                "size", Files.size(destination), "modificationTime", System.currentTimeMillis(),
                "dataChange", true, "stats", "{\"numRecords\":1}"));
        Files.writeString(table.resolve("_delta_log/00000000000000000001.json"),
                new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(add) + "\n");
    }

    static org.apache.doris.connector.cache.CatalogMetaCache cache(Connector connector) throws Exception {
        var field = connector.getClass().getDeclaredField("metaCache");
        field.setAccessible(true);
        return (org.apache.doris.connector.cache.CatalogMetaCache) field.get(connector);
    }

    static Path prepareRivalData(Path path) throws Exception {
        try (var fileIO = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var type = io.delta.kernel.types.IntegerType.INTEGER;
            var schema = new io.delta.kernel.types.StructType().add("ID", type);
            var values = io.delta.kernel.internal.util.VectorUtils.buildColumnVector(List.of(17), type);
            var batch = new io.delta.kernel.data.FilteredColumnarBatch(
                    new io.delta.kernel.defaults.internal.data.DefaultColumnarBatch(1, schema,
                            new io.delta.kernel.data.ColumnVector[] {values}), Optional.empty());
            DeltaLakeEngine.create(fileIO).getParquetHandler().writeParquetFileAtomically(path.toString(),
                    io.delta.kernel.internal.util.Utils.singletonCloseableIterator(batch));
        }
        return path;
    }

    @Test
    void removesOnlyItsPristineV0() throws Exception {
        var original = create("a");
        Assertions.assertInstanceOf(DeltaLakeCreatedTable.class, original);
        rollback(original);
        Assertions.assertFalse(Files.exists(table));
    }

    static DorisConnectorException assertRejectedRollback(Executable rollback, Path v0) throws Exception {
        byte[] original = Files.readAllBytes(v0);
        Throwable failure = null;
        try {
            rollback.execute();
        } catch (Throwable caught) {
            failure = caught;
        }
        Throwable observed = failure;
        Assertions.assertAll(
                () -> Assertions.assertInstanceOf(DorisConnectorException.class, observed),
                () -> Assertions.assertArrayEquals(original, Files.readAllBytes(v0), "Rollback changed pristine v0"));
        var rejected = (DorisConnectorException) observed;
        Assertions.assertTrue(rejected.getMessage().contains("skipped"), rejected::getMessage);
        Assertions.assertTrue(rejected.getMessage().contains("identity"), rejected::getMessage);
        return rejected;
    }

    @Test
    void serializedReceiptRetainsItsOwnerWithoutRetainingResources() throws Exception {
        var original = (DeltaLakeCreatedTable) create("original");
        byte[] bytes;
        try (var buffer = new ByteArrayOutputStream(); var output = new ObjectOutputStream(buffer)) {
            output.writeObject(original);
            bytes = buffer.toByteArray();
        }
        DeltaLakeCreatedTable restored;
        try (var input = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            restored = (DeltaLakeCreatedTable) input.readObject();
        }
        Assertions.assertNotSame(original.ownerToken(), restored.ownerToken());
        Assertions.assertEquals(original.ownerToken(), restored.ownerToken());
        rollback(restored);
        Assertions.assertFalse(Files.exists(table));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void replacementFilesystemResolverCannotRollBackAnEarlierCreation(boolean sameWarehouse) throws Exception {
        var receipt = create("original");
        Path replacementWarehouse = sameWarehouse ? warehouse : Files.createDirectory(warehouse.resolve("second"));
        try (var replacement = new DeltaLakeConnectorProvider().create(
                Map.of("warehouse", replacementWarehouse.toString()), new RecordingConnectorContext());
                var metadata = replacement.getMetadata(null)) {
            var failure = assertRejectedRollback(() -> metadata.dropTable(null, receipt),
                    table.resolve("_delta_log/00000000000000000000.json"));
            Assertions.assertTrue(failure.getMessage().contains("does not belong"));
            Assertions.assertTrue(Files.isDirectory(table));
        }
    }

    @Test
    void defaultResolverCannotAssumeOwnershipOfAFilesystemCreation() throws Exception {
        var receipt = (DeltaLakeCreation) create("original");
        var resolver = new DeltaLakeTableResolver() {
            @Override
            public List<String> listDatabases() {
                throw new AssertionError("Rollback must not resolve names");
            }

            @Override
            public List<String> listTables(String database) {
                throw new AssertionError("Rollback must not resolve names");
            }

            @Override
            public Optional<DeltaLakeTableReference> tableLocation(String database, String name) {
                throw new AssertionError("Rollback must not resolve names");
            }
        };
        try (var fileIO = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            assertRejectedRollback(() -> resolver.rollbackCreate(DeltaLakeEngine.create(fileIO), receipt),
                    table.resolve("_delta_log/00000000000000000000.json"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void receiptMatchesTheCommittedV0AndNeedsNeitherStorageNorStatementScope(String mapping) throws Exception {
        var session = new TestingConnectorSession("create");
        try (var metadata = connector.getMetadata(session)) {
            metadata.createTable(session, DeltaLakeDdlTest.table("table").properties(Map.of(
                    "delta.columnMapping.mode", mapping, "delta.enableInCommitTimestamps", "true",
                    "delta.enableRowTracking", "true")).build());
            var receipt = metadata.getTableHandleForDdl(session, "db", "table").orElseThrow();
            var writes = connector.getWritePlanProvider();
            var binding = new TestingConnectorSession("bind");
            var handle = metadata.getTableHandle(binding, "db", "table").orElseThrow();
            String actual = writes.getWriteMetadataIdentity(binding, handle);
            Assertions.assertEquals(actual,
                    writes.getWriteMetadataIdentity(TestingConnectorSession.receiptSession(), receipt));
            Path moved = warehouse.resolve("unavailable");
            Files.move(table, moved);
            try {
                Assertions.assertEquals(actual,
                        writes.getWriteMetadataIdentity(TestingConnectorSession.receiptSession(), receipt));
            } finally {
                Files.move(moved, table);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expectedIdentityRejectsReplacementOrAppendAndRollbackRetainsTheChangedTarget(boolean append)
            throws Exception {
        var created = create("create");
        var writes = connector.getWritePlanProvider();
        String expected = writes.getWriteMetadataIdentity(TestingConnectorSession.receiptSession(), created);
        if (append) {
            Files.writeString(table.resolve("foreign.parquet"), "other writer");
            Files.writeString(table.resolve("_delta_log/00000000000000000001.json"),
                    "{\"add\":{\"path\":\"foreign.parquet\",\"size\":12,\"modificationTime\":1,"
                            + "\"partitionValues\":{},\"dataChange\":true}}\n");
        } else {
            Files.move(table, warehouse.resolve("original"));
            create("replacement");
        }
        Path protectedLog = table.resolve("_delta_log/" + (append
                ? "00000000000000000001.json" : "00000000000000000000.json"));
        byte[] originalBytes = Files.readAllBytes(protectedLog);
        var session = new TestingConnectorSession("bind");
        try (var metadata = connector.getMetadata(session)) {
            var handle = metadata.getTableHandle(session, "db", "table").orElseThrow();
            Assertions.assertNotEquals(expected, writes.getWriteMetadataIdentity(session, handle));
            var request = new Request(handle, writes.getWriteColumns(session, handle, Optional.empty()).orElseThrow(),
                    expected);
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> writes.planWrite(session, request));
            Assertions.assertTrue(failure.getMessage().contains("write metadata changed after binding"),
                    failure::getMessage);
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> rollback(created));
        Assertions.assertArrayEquals(originalBytes, Files.readAllBytes(protectedLog));
        Assertions.assertFalse(Files.exists(table.resolve("_delta_log/00000000000000000002.json")));
        if (append) {
            Assertions.assertEquals("other writer", Files.readString(table.resolve("foreign.parquet")));
        }
    }

    @Test
    void finalDirectoryRemovalCannotUnlinkAReplacementFile() throws Exception {
        Path slot = warehouse.resolve("slot");
        Files.createDirectory(slot);
        DeltaLakeCreatedTable.deleteEmptyDirectory(slot);
        Files.writeString(slot, "replacement");
        Assertions.assertThrows(IOException.class, () -> DeltaLakeCreatedTable.deleteEmptyDirectory(slot));
        Assertions.assertEquals("replacement", Files.readString(slot));
    }

    @Test
    void neverFollowsAReplacementLinkToTheOriginalUuid() throws Exception {
        var original = create("a");
        Path renamed = warehouse.resolve("renamed");
        Files.move(table, renamed);
        Files.createSymbolicLink(table, renamed);
        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> rollback(original));
        Assertions.assertTrue(failure.getMessage().contains("directory changed"));
        Assertions.assertTrue(Files.exists(renamed.resolve("_delta_log/00000000000000000000.json")));
        Assertions.assertTrue(Files.isSymbolicLink(table));
    }

    @Test
    void preservesRetentionReasonAndCleansRootAnchorWhenLogBecomesAFile() throws Exception {
        var receipt = (DeltaLakeCreatedTable) create("a");
        Path log = table.resolve("_delta_log");
        try (DeltaLakeFileIO io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            // Replace the checked log after Kernel loads v0, before rollback inspects the anchored directory.
            var engine = new DefaultEngine(io) {
                @Override
                public List<MetricsReporter> getMetricsReporters() {
                    return List.of(report -> {
                        try {
                            Files.move(log, warehouse.resolve("original-log"));
                            Files.writeString(log, "replacement");
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    });
                }
            };
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> receipt.rollback(engine));
            Assertions.assertTrue(failure.getMessage().contains("Retaining failed CTAS table"), failure::getMessage);
            Assertions.assertEquals(1, failure.getSuppressed().length);
            Assertions.assertInstanceOf(FileSystemException.class, failure.getSuppressed()[0]);
        }
        try (Stream<Path> remaining = Files.list(table)) {
            Assertions.assertEquals(List.of(log), remaining.toList());
        }
        Assertions.assertEquals("replacement", Files.readString(log));
    }

    @Test
    void preservesAReplacementAtTheSameName() throws Exception {
        var original = create("a");
        var dropper = new TestingConnectorSession("drop");
        try (ConnectorMetadata metadata = connector.getMetadata(dropper)) {
            metadata.dropTable(dropper, metadata.getTableHandle(dropper, "db", "table").orElseThrow());
        }
        var replacement = create("b");
        Assertions.assertNotEquals(((DeltaLakeCreatedTable) original).id(), ((DeltaLakeCreatedTable) replacement).id());
        byte[] versionZero = Files.readAllBytes(table.resolve("_delta_log/00000000000000000000.json"));
        Assertions.assertThrows(DorisConnectorException.class, () -> rollback(original));
        Assertions.assertArrayEquals(versionZero,
                Files.readAllBytes(table.resolve("_delta_log/00000000000000000000.json")));
    }

    @Test
    void preservesAnAppendAndAnUncommittedForeignFile() throws Exception {
        var original = create("a");
        Path file = Files.writeString(table.resolve("foreign.parquet"), "other writer");
        // No append is visible yet. Even a version-zero Delta table may contain another writer's file.
        Assertions.assertThrows(DorisConnectorException.class, () -> rollback(original));
        Assertions.assertEquals("other writer", Files.readString(file));
        Path next = Files.writeString(table.resolve("_delta_log/00000000000000000001.json"),
                "{\"add\":{\"path\":\"foreign.parquet\",\"size\":12,\"modificationTime\":1,"
                        + "\"partitionValues\":{},\"dataChange\":true}}\n");
        Assertions.assertThrows(DorisConnectorException.class, () -> rollback(original));
        Assertions.assertTrue(Files.exists(next));
        Assertions.assertEquals("other writer", Files.readString(file));
    }

    @Test
    void failedSecondCreateClearsPreviousCreationReceipt() throws Exception {
        var session = new TestingConnectorSession("a");
        try (ConnectorMetadata metadata = connector.getMetadata(session)) {
            metadata.createTable(session, DeltaLakeDdlTest.table("table").build());
            Assertions.assertInstanceOf(DeltaLakeCreation.class,
                    metadata.getTableHandleForDdl(session, "db", "table").orElseThrow());
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(session, DeltaLakeDdlTest.table("table").build()));
            Assertions.assertInstanceOf(DeltaLakeTableHandle.class,
                    metadata.getTableHandleForDdl(new TestingConnectorSession("after"), "db", "table").orElseThrow());
        }
    }

    @Test
    void rollsBackReservedDirectoriesWhenCreateThrowsError() throws Exception {
        try (DeltaLakeFileIO io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var resolver = new DeltaLakeFileSystemTableResolver(warehouse.toString(), io);
            var engine = new DeltaLakeEngine(io) {
                @Override
                public JsonHandler getJsonHandler() {
                    return new DefaultJsonHandler(io) {
                        @Override
                        public void writeJsonFileAtomically(String filePath, CloseableIterator<Row> data,
                                boolean overwrite) {
                            throw new AssertionError("injected create error");
                        }
                    };
                }
            };
            AssertionError error = Assertions.assertThrows(AssertionError.class,
                    () -> resolver.createTable(engine, DeltaLakeDdlTest.table("table").build()));
            Assertions.assertEquals("injected create error", error.getMessage());
            Assertions.assertFalse(Files.exists(table));
        }
    }
}
