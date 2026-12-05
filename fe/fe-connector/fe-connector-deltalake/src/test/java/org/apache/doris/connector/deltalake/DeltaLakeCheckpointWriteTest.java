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


import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultParquetHandler;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.exceptions.CheckpointAlreadyExistsException;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.commons.pool2.impl.GenericKeyedObjectPool;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Timeout(60)
class DeltaLakeCheckpointWriteTest extends DeltaLakeWriteTestBase {
    @ParameterizedTest
    @ValueSource(strings = {"hasNext", "next"})
    void failedInputCannotPublishAPrefixCheckpointOrLoseActiveFiles(String failurePoint) throws Exception {
        Path v0 = DeltaLakeTestTables.commit(table, 0, "table-id", DATA);
        for (String name : new String[] {"a.parquet", "b.parquet"}) {
            Files.writeString(v0, JSON.writeValueAsString(Map.of("add", Map.of("path", name,
                    "partitionValues", Map.of(), "size", 1, "modificationTime", 1, "dataChange", true))) + "\n",
                    StandardOpenOption.APPEND);
        }
        Assertions.assertEquals(Set.of("a.parquet", "b.parquet"), activeFiles(runtime));
        Path prefix = warehouse.resolve("prefix.json");
        Files.writeString(prefix, String.join("\n", Files.readAllLines(v0).subList(0, 3)) + "\n");
        var status = runtime.engine.getFileSystemClient().getFileStatus(prefix.toUri().toString());
        var batches = runtime.engine.getJsonHandler().readJsonFiles(DeltaKernelCompat.singleLogFile(status),
                SingleAction.CHECKPOINT_SCHEMA, Optional.empty());
        var sentinel = new IllegalStateException("injected second batch " + failurePoint);
        var input = new CloseableIterator<FilteredColumnarBatch>() {
            private boolean emitted;

            @Override
            public boolean hasNext() {
                if (emitted) {
                    if ("hasNext".equals(failurePoint)) {
                        throw sentinel;
                    }
                    return true;
                }
                return batches.hasNext();
            }

            @Override
            public FilteredColumnarBatch next() {
                if (emitted) {
                    throw sentinel;
                }
                emitted = true;
                ColumnarBatch batch = batches.next();
                Assertions.assertEquals(3, batch.getSize());
                return new FilteredColumnarBatch(batch, Optional.empty());
            }

            @Override
            public void close() throws java.io.IOException {
                batches.close();
            }
        };
        Path checkpoint = table.resolve("_delta_log/00000000000000000000.checkpoint.parquet");
        Assertions.assertSame(sentinel, Assertions.assertThrows(IllegalStateException.class,
                () -> runtime.engine.getParquetHandler().writeParquetFileAtomically(
                        location + "/_delta_log/" + checkpoint.getFileName(), input)));
        Set<String> coldFiles;
        try (var cold = new DeltaLakeRuntime(runtime.properties, new RecordingConnectorContext())) {
            coldFiles = activeFiles(cold);
        }
        Assertions.assertAll(
                () -> Assertions.assertFalse(Files.exists(checkpoint), "Partial checkpoint was published"),
                () -> Assertions.assertEquals(Set.of("a.parquet", "b.parquet"), coldFiles,
                        "Cold read lost an active AddFile"),
                () -> Assertions.assertFalse(Files.exists(table.resolve("_delta_log/_last_checkpoint"))));
    }

    private static FilteredColumnarBatch ints(boolean failSecondRow) {
        ColumnVector values = new ColumnVector() {
            @Override
            public DataType getDataType() {
                return IntegerType.INTEGER;
            }

            @Override
            public int getSize() {
                return 2;
            }

            @Override
            public boolean isNullAt(int row) {
                return false;
            }

            @Override
            public int getInt(int row) {
                if (failSecondRow && row == 1) {
                    throw new IllegalStateException("injected column encoding failure");
                }
                return row + 17;
            }

            @Override
            public void close() {
            }
        };
        return new FilteredColumnarBatch(new DefaultColumnarBatch(2, DATA, new ColumnVector[] {values}),
                Optional.empty());
    }

    private void noTemporaryFiles() throws IOException {
        try (var files = Files.walk(warehouse)) {
            Assertions.assertFalse(files.anyMatch(path -> path.getFileName().toString().endsWith(".tmp")));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void inputCloseMustSucceedBeforePublishingAndCannotHideThePrimaryError(boolean failDuringRead) throws Exception {
        Path target = warehouse.resolve("close.parquet");
        var primary = new IllegalStateException("injected input read failure");
        var closing = new IOException("injected input close failure");
        AtomicInteger closed = new AtomicInteger();
        var data = new CloseableIterator<FilteredColumnarBatch>() {
            boolean emitted;

            @Override
            public boolean hasNext() {
                if (emitted && failDuringRead) {
                    throw primary;
                }
                return !emitted;
            }

            @Override
            public FilteredColumnarBatch next() {
                emitted = true;
                return ints(false);
            }

            @Override
            public void close() throws IOException {
                closed.incrementAndGet();
                Assertions.assertFalse(Files.exists(target), "Published before input close");
                throw closing;
            }
        };
        var failure = Assertions.assertThrows(Exception.class,
                () -> runtime.engine.getParquetHandler().writeParquetFileAtomically(target.toString(), data));
        if (failDuringRead) {
            Assertions.assertSame(primary, failure);
            Assertions.assertTrue(List.of(failure.getSuppressed()).contains(closing));
        } else {
            Assertions.assertSame(closing, failure);
        }
        Assertions.assertEquals(1, closed.get());
        Assertions.assertFalse(Files.exists(target));
        noTemporaryFiles();
    }

    @Test
    void emptyInputClosesOnceWithoutPublishing() throws Exception {
        Path target = warehouse.resolve("empty.parquet");
        AtomicInteger closes = new AtomicInteger();
        var data = new CloseableIterator<FilteredColumnarBatch>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public FilteredColumnarBatch next() {
                throw new AssertionError("Empty input was advanced");
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        Assertions.assertThrows(java.util.NoSuchElementException.class,
                () -> runtime.engine.getParquetHandler().writeParquetFileAtomically(target.toString(), data));
        Assertions.assertEquals(1, closes.get());
        Assertions.assertFalse(Files.exists(target));
        noTemporaryFiles();
    }

    @Test
    void snapshotFailureDoesNotPublishAndExistingCheckpointCannotBeReplaced() throws Exception {
        create();
        try (var seed = txn(latest(), "e-f")) {
            report(seed, "e-f", 1);
            report(seed, "e-f", 2);
            seed.commit();
        }
        var snapshot = latest();
        var primary = new IllegalStateException("injected checkpoint cursor failure");
        var faulty = new DeltaLakeEngine(runtime.fileIO()) {
            @Override
            public ParquetHandler getParquetHandler() {
                return new DefaultParquetHandler(runtime.fileIO()) {
                    @Override
                    public void writeParquetFileAtomically(String path,
                            CloseableIterator<FilteredColumnarBatch> input) throws IOException {
                        var data = new CloseableIterator<FilteredColumnarBatch>() {
                            boolean emitted;

                            @Override
                            public boolean hasNext() {
                                if (emitted) {
                                    throw primary;
                                }
                                return input.hasNext();
                            }

                            @Override
                            public FilteredColumnarBatch next() {
                                emitted = true;
                                return input.next();
                            }

                            @Override
                            public void close() throws IOException {
                                input.close();
                            }
                        };
                        runtime.engine.getParquetHandler().writeParquetFileAtomically(path, data);
                    }
                };
            }
        };
        var failure = Assertions.assertThrows(Exception.class, () -> snapshot.writeCheckpoint(faulty));
        Throwable cause = failure;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        Assertions.assertSame(primary, cause);
        Path checkpoint = table.resolve("_delta_log/00000000000000000001.checkpoint.parquet");
        Path marker = table.resolve("_delta_log/_last_checkpoint");
        Assertions.assertFalse(Files.exists(checkpoint));
        Assertions.assertFalse(Files.exists(marker));
        noTemporaryFiles();
        snapshot.writeCheckpoint(runtime.engine);
        byte[] checkpointBytes = Files.readAllBytes(checkpoint);
        byte[] markerBytes = Files.readAllBytes(marker);
        Assertions.assertThrows(CheckpointAlreadyExistsException.class, () -> snapshot.writeCheckpoint(runtime.engine));
        Assertions.assertArrayEquals(checkpointBytes, Files.readAllBytes(checkpoint));
        Assertions.assertArrayEquals(markerBytes, Files.readAllBytes(marker));
        try (var cold = new DeltaLakeRuntime(runtime.properties, new RecordingConnectorContext())) {
            Assertions.assertEquals(1, TableManager.loadSnapshot(location).build(cold.engine).getVersion());
            Assertions.assertEquals(Set.of(name("e-f", 1), name("e-f", 2)), activeFiles(cold));
        }
    }

    @Test
    void concurrentAtomicWritersPublishExactlyOneCompleteFile() throws Exception {
        Path target = warehouse.resolve("race.parquet");
        CyclicBarrier barrier = new CyclicBarrier(2);
        var workers = Executors.newFixedThreadPool(2);
        try {
            var tasks = new ArrayList<java.util.concurrent.Future<Boolean>>();
            for (int i = 0; i < 2; i++) {
                tasks.add(workers.submit(() -> {
                    var input = new CloseableIterator<FilteredColumnarBatch>() {
                        boolean emitted;

                        @Override
                        public boolean hasNext() {
                            return !emitted;
                        }

                        @Override
                        public FilteredColumnarBatch next() {
                            emitted = true;
                            return ints(false);
                        }

                        @Override
                        public void close() {
                            try {
                                barrier.await(10, TimeUnit.SECONDS);
                            } catch (Exception e) {
                                throw new IllegalStateException(e);
                            }
                        }
                    };
                    try {
                        runtime.engine.getParquetHandler().writeParquetFileAtomically(target.toString(), input);
                        return true;
                    } catch (FileAlreadyExistsException expected) {
                        return false;
                    }
                }));
            }
            int winners = 0;
            for (var task : tasks) {
                winners += task.get(20, TimeUnit.SECONDS) ? 1 : 0;
            }
            Assertions.assertEquals(1, winners);
            byte[] winner = Files.readAllBytes(target);
            Assertions.assertThrows(FileAlreadyExistsException.class, () -> runtime.engine.getParquetHandler()
                    .writeParquetFileAtomically(target.toString(), Utils.singletonCloseableIterator(ints(false))));
            Assertions.assertArrayEquals(winner, Files.readAllBytes(target));
            try (var batches = runtime.engine.getParquetHandler().readParquetFiles(Utils.singletonCloseableIterator(
                    runtime.fileIO().getFileStatus(target.toString())), DATA, Optional.empty())) {
                Assertions.assertTrue(batches.hasNext());
                Assertions.assertEquals(2, batches.next().getData().getSize());
                Assertions.assertFalse(batches.hasNext());
            }
            noTemporaryFiles();
        } finally {
            workers.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"atomic", "hasNext", "next"})
    void parquetInternalAbortReleasesItsOutputEvenWithoutWriterClose(String operation) throws Exception {
        boolean multiFile = !"atomic".equals(operation);
        try (var clients = new DeltaLakeVendedFileIO.Clients(new Configuration(), new RecordingConnectorContext());
                var io = vended(clients)) {
            var pool = pool(clients);
            var engine = DeltaLakeEngine.create(io);
            Path target = warehouse.resolve(multiFile ? "multi" : "failed.parquet");
            if (multiFile) {
                try (var output = engine.getParquetHandler().writeParquetFiles(target.toString(),
                        Utils.singletonCloseableIterator(ints(true)), List.of())) {
                    var failure = Assertions.assertThrows(IllegalStateException.class, () -> {
                        if ("next".equals(operation)) {
                            output.next();
                        } else {
                            output.hasNext();
                        }
                    });
                    Assertions.assertEquals("injected column encoding failure", failure.getMessage());
                    Assertions.assertEquals(0, pool.getNumActive());
                }
            } else {
                var failure = Assertions.assertThrows(IllegalStateException.class, () -> engine.getParquetHandler()
                        .writeParquetFileAtomically(target.toString(), Utils.singletonCloseableIterator(ints(true))));
                Assertions.assertEquals("injected column encoding failure", failure.getMessage());
                Assertions.assertFalse(Files.exists(target));
            }
            Assertions.assertEquals(0, pool.getNumActive());
            Assertions.assertEquals(1, pool.getBorrowedCount());
            Assertions.assertEquals(1, pool.getReturnedCount());
            engine.getParquetHandler().writeParquetFileAtomically(warehouse.resolve("retry.parquet").toString(),
                    Utils.singletonCloseableIterator(ints(false)));
            Assertions.assertEquals(0, pool.getNumActive());
            Assertions.assertEquals(2, pool.getReturnedCount());
            noTemporaryFiles();
        }
    }

    private static DeltaLakeVendedFileIO vended(DeltaLakeVendedFileIO.Clients clients) {
        var grant = new DeltaLakeVendedFileIO.Grant("table",
                Map.of("AWS_ACCESS_KEY", "id", "AWS_SECRET_KEY", "secret", "AWS_TOKEN", "token"), 0,
                DeltaLakeVendedFileIO.AccessMode.READ_WRITE);
        return new DeltaLakeVendedFileIO(clients, grant, () -> Assertions.fail("Unexpected grant refresh"));
    }

    @SuppressWarnings("unchecked")
    private static GenericKeyedObjectPool<DeltaLakeVendedFileIO.Grant, DeltaLakeFileIO> pool(
            DeltaLakeVendedFileIO.Clients clients) throws Exception {
        var field = clients.getClass().getDeclaredField("pool");
        field.setAccessible(true);
        return (GenericKeyedObjectPool<DeltaLakeVendedFileIO.Grant, DeltaLakeFileIO>) field.get(clients);
    }

    private static Configuration clientConfiguration(DeltaLakeVendedFileIO.Clients clients) throws Exception {
        var field = clients.getClass().getDeclaredField("base");
        field.setAccessible(true);
        return (Configuration) field.get(clients);
    }

    @Test
    void lazyIteratorCloseFailurePreservesCompletedFileAndDoesNotReopenResources() throws Exception {
        try (var clients = new DeltaLakeVendedFileIO.Clients(new Configuration(), new RecordingConnectorContext());
                var io = vended(clients)) {
            var pool = pool(clients);
            var closing = new IOException("injected lazy input close");
            AtomicInteger closes = new AtomicInteger();
            var data = new CloseableIterator<FilteredColumnarBatch>() {
                boolean emitted;

                @Override
                public boolean hasNext() {
                    return !emitted;
                }

                @Override
                public FilteredColumnarBatch next() {
                    emitted = true;
                    return ints(false);
                }

                @Override
                public void close() throws IOException {
                    closes.incrementAndGet();
                    throw closing;
                }
            };
            var output = DeltaLakeEngine.create(io).getParquetHandler().writeParquetFiles(
                    warehouse.resolve("closed-files").toString(), data, List.of());
            var status = output.next();
            Path file = Path.of(new org.apache.hadoop.fs.Path(status.getPath()).toUri());
            byte[] before = Files.readAllBytes(file);
            Assertions.assertSame(closing, Assertions.assertThrows(IOException.class, output::close));
            Assertions.assertFalse(output.hasNext());
            Assertions.assertThrows(java.util.NoSuchElementException.class, output::next);
            output.close();
            Assertions.assertEquals(1, closes.get());
            Assertions.assertArrayEquals(before, Files.readAllBytes(file));
            Assertions.assertEquals(0, pool.getNumActive());
            Assertions.assertEquals(pool.getBorrowedCount(), pool.getReturnedCount());
        }
    }

    @Test
    void invalidInputPathNeverBorrowsAVendedClient() throws Exception {
        try (var clients = new DeltaLakeVendedFileIO.Clients(new Configuration(), new RecordingConnectorContext());
                var io = vended(clients)) {
            var pool = pool(clients);
            Assertions.assertThrows(IllegalArgumentException.class, () -> io.newInputFile("", 0).newStream());
            Assertions.assertEquals(0, pool.getNumActive());
            Assertions.assertEquals(0, pool.getBorrowedCount());
        }
    }

    public static class CloseErrorFileSystem extends RawLocalFileSystem {
        @Override
        protected OutputStream createOutputStreamWithMode(org.apache.hadoop.fs.Path path, boolean append,
                FsPermission permission) throws IOException {
            return new FilterOutputStream(super.createOutputStreamWithMode(path, append, permission)) {
                @Override
                public void write(int value) throws IOException {
                    out.write(value);
                    throw new IOException("injected stream write failure");
                }

                @Override
                public void write(byte[] data, int offset, int length) throws IOException {
                    out.write(data, offset, 1);
                    throw new IOException("injected stream write failure");
                }

                @Override
                public void close() throws IOException {
                    out.close();
                    throw new AssertionError("injected close Error");
                }
            };
        }
    }

    @Test
    void abortReleasesTheLeaseAndDeletesTempEvenWhenStreamCloseThrowsError() throws Exception {
        var configuration = new Configuration();
        configuration.setClass("fs.file.impl", CloseErrorFileSystem.class, FileSystem.class);
        var clients = new DeltaLakeVendedFileIO.Clients(configuration, new RecordingConnectorContext());
        clientConfiguration(clients).setClass("fs.file.impl", CloseErrorFileSystem.class, FileSystem.class);
        try (clients; var io = vended(clients)) {
            var pool = pool(clients);
            var stream = io.newOutputFile(warehouse.resolve("error.parquet").toString()).create(true);
            var failure = Assertions.assertThrows(IOException.class, () -> stream.write(new byte[128 * 1024]));
            Assertions.assertEquals("injected stream write failure", failure.getMessage());
            Assertions.assertEquals(1, failure.getSuppressed().length);
            Assertions.assertInstanceOf(AssertionError.class, failure.getSuppressed()[0]);
            Assertions.assertEquals(0, pool.getNumActive());
            Assertions.assertEquals(1, pool.getReturnedCount());
            stream.close();
            Assertions.assertEquals(1, pool.getReturnedCount());
            noTemporaryFiles();
        }
    }

    @Test
    void lazyWriterFailureKeepsAlreadyCompletedFiles() throws Exception {
        var conf = new Configuration();
        conf.setLong("delta.kernel.default.parquet.writer.targetMaxFileSize", 1);
        var clients = new DeltaLakeVendedFileIO.Clients(conf, new RecordingConnectorContext());
        clientConfiguration(clients).setLong("delta.kernel.default.parquet.writer.targetMaxFileSize", 1);
        try (clients; var io = vended(clients)) {
            var engine = DeltaLakeEngine.create(io);
            var pool = pool(clients);
            var values = VectorUtils.buildColumnVector(java.util.stream.IntStream.range(0, 4096).boxed().toList(),
                    IntegerType.INTEGER);
            var firstBatch = new FilteredColumnarBatch(new DefaultColumnarBatch(4096, DATA,
                    new ColumnVector[] {values}), Optional.empty());
            var batches = Utils.toCloseableIterator(List.of(firstBatch, ints(true)).iterator());
            try (var output = engine.getParquetHandler().writeParquetFiles(warehouse.resolve("files").toString(),
                    batches, List.of())) {
                var first = output.next();
                Path path = Path.of(new org.apache.hadoop.fs.Path(first.getPath()).toUri());
                byte[] bytes = Files.readAllBytes(path);
                var failure = Assertions.assertThrows(IllegalStateException.class, () -> {
                    while (output.hasNext()) {
                        output.next();
                    }
                });
                Assertions.assertEquals("injected column encoding failure", failure.getMessage());
                Assertions.assertEquals(0, pool.getNumActive());
                Assertions.assertArrayEquals(bytes, Files.readAllBytes(path));
            }
            Assertions.assertEquals(pool.getBorrowedCount(), pool.getReturnedCount());
        }
    }

    @Test
    void concurrentCommitAndAbortReturnOneOutputLease() throws Exception {
        try (var clients = new DeltaLakeVendedFileIO.Clients(new Configuration(), new RecordingConnectorContext());
                var io = vended(clients)) {
            var pending = io.openWrite(warehouse.resolve("terminal.parquet").toString(), true, false, true);
            pending.write(7);
            pending.close();
            var barrier = new CyclicBarrier(2);
            var workers = Executors.newFixedThreadPool(2);
            try {
                var commit = workers.submit(() -> {
                    barrier.await(10, TimeUnit.SECONDS);
                    pending.commit();
                    return null;
                });
                var abort = workers.submit(() -> {
                    barrier.await(10, TimeUnit.SECONDS);
                    pending.abort(new IOException("cancelled"));
                    return null;
                });
                commit.get(20, TimeUnit.SECONDS);
                abort.get(20, TimeUnit.SECONDS);
            } finally {
                workers.shutdownNow();
            }
            Assertions.assertEquals(0, pool(clients).getNumActive());
            Assertions.assertEquals(1, pool(clients).getBorrowedCount());
            Assertions.assertEquals(1, pool(clients).getReturnedCount());
            Path target = warehouse.resolve("terminal.parquet");
            if (Files.exists(target)) {
                Assertions.assertArrayEquals(new byte[] {7}, Files.readAllBytes(target));
            }
            noTemporaryFiles();
        }
    }

    private static FilteredColumnarBatch binaryBatch() {
        var random = new java.util.Random(17);
        List<byte[]> data = new ArrayList<>();
        for (int i = 0; i < 128; i++) {
            byte[] value = new byte[96 * 1024];
            random.nextBytes(value);
            data.add(value);
        }
        var type = io.delta.kernel.types.BinaryType.BINARY;
        var schema = new io.delta.kernel.types.StructType().add("payload", type);
        return new FilteredColumnarBatch(new DefaultColumnarBatch(data.size(), schema,
                new ColumnVector[] {VectorUtils.buildColumnVector(data, type)}), Optional.empty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"put-success", "put-read-failure", "put-close-failure", "put-412", "put-409",
            "put-other409", "mpu-success", "mpu-read-failure", "mpu-close-failure", "mpu-412", "mpu-409",
            "mpu-other409"})
    void s3PublicationWaitsForInputCloseAndUsesConditionalPutOrComplete(String outcome) throws Exception {
        boolean multipart = outcome.startsWith("mpu");
        var stub = new S3CheckpointStub(outcome);
        var server = DeltaLakeFileIOWriteTest.s3Server(stub::handle);
        var conf = DeltaLakeFileIOWriteTest.s3Configuration(server);
        conf.setInt("fs.s3a.multipart.size", 5 * 1024 * 1024);
        conf.setInt("fs.s3a.retry.limit", 0);
        conf.setInt("fs.s3a.attempts.maximum", 1);
        conf.set("parquet.compression", "UNCOMPRESSED");
        conf.setBoolean("parquet.enable.dictionary", false);
        conf.setInt("parquet.block.size", 1024 * 1024);
        var readFailure = new IllegalStateException("injected second S3 batch");
        var closeFailure = new IOException("injected S3 input close");
        AtomicInteger closes = new AtomicInteger();
        try (var io = new DeltaLakeFileIO(conf, new RecordingConnectorContext())) {
            var engine = DeltaLakeEngine.create(io);
            var payload = multipart ? binaryBatch() : ints(false);
            var data = new CloseableIterator<FilteredColumnarBatch>() {
                boolean emitted;

                @Override
                public boolean hasNext() {
                    if (emitted && outcome.endsWith("read-failure")) {
                        if (multipart) {
                            try {
                                Assertions.assertTrue(stub.partUploaded.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException(e);
                            }
                        }
                        stub.visible.set("old-object");
                        throw readFailure;
                    }
                    return !emitted;
                }

                @Override
                public FilteredColumnarBatch next() {
                    emitted = true;
                    return payload;
                }

                @Override
                public void close() throws IOException {
                    closes.incrementAndGet();
                    if (multipart) {
                        try {
                            Assertions.assertTrue(stub.partUploaded.await(10, TimeUnit.SECONDS),
                                    "Parquet output never uploaded a part before input close");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                    }
                    Assertions.assertEquals(0, stub.successful.get(), "Published before input close");
                    Assertions.assertEquals(0, stub.completes.get());
                    Assertions.assertEquals(0, stub.puts.get());
                    if (!outcome.endsWith("success")) {
                        stub.visible.set("old-object");
                    }
                    if (outcome.endsWith("close-failure")) {
                        throw closeFailure;
                    }
                }
            };
            String path = "s3a://warehouse/_delta_log/checkpoint.parquet";
            if (outcome.endsWith("success")) {
                engine.getParquetHandler().writeParquetFileAtomically(path, data);
                Assertions.assertEquals("winner", stub.visible.get());
                Assertions.assertEquals(1, stub.successful.get());
            } else {
                var failure = Assertions.assertThrows(Exception.class,
                        () -> engine.getParquetHandler().writeParquetFileAtomically(path, data));
                if (outcome.endsWith("read-failure")) {
                    Assertions.assertSame(readFailure, failure);
                } else if (outcome.endsWith("close-failure")) {
                    Assertions.assertSame(closeFailure, failure);
                } else if (outcome.endsWith("other409")) {
                    Assertions.assertFalse(failure instanceof FileAlreadyExistsException, failure.toString());
                } else {
                    Assertions.assertInstanceOf(FileAlreadyExistsException.class, failure);
                }
                Assertions.assertEquals("old-object", stub.visible.get());
                Assertions.assertEquals(0, stub.successful.get());
            }
            Assertions.assertEquals(1, closes.get());
            if (multipart) {
                Assertions.assertTrue(stub.parts.get() > 0, "Parquet fixture did not reach multipart upload");
                if (outcome.endsWith("failure")) {
                    Assertions.assertEquals(0, stub.completes.get());
                    Assertions.assertEquals(1, stub.aborts.get());
                } else {
                    Assertions.assertTrue(stub.completes.get() > 0);
                }
                Assertions.assertEquals(0, stub.puts.get());
            } else if (outcome.endsWith("failure")) {
                Assertions.assertEquals(0, stub.puts.get());
            } else {
                Assertions.assertTrue(stub.puts.get() > 0);
            }
            Assertions.assertTrue(stub.headers.stream().allMatch("*"::equals), stub.headers.toString());
            if (!outcome.endsWith("failure")) {
                Assertions.assertFalse(stub.headers.isEmpty());
            }
            Assertions.assertTrue(stub.paths.stream().noneMatch(uri -> uri.contains(".tmp")));
        } finally {
            server.stop(0);
        }
    }

    private static final class S3CheckpointStub {
        private final String outcome;
        private final java.util.concurrent.atomic.AtomicReference<String> visible =
                new java.util.concurrent.atomic.AtomicReference<>();
        private final AtomicInteger puts = new AtomicInteger();
        private final AtomicInteger parts = new AtomicInteger();
        private final AtomicInteger completes = new AtomicInteger();
        private final AtomicInteger successful = new AtomicInteger();
        private final AtomicInteger aborts = new AtomicInteger();
        private final java.util.concurrent.CountDownLatch partUploaded = new java.util.concurrent.CountDownLatch(1);
        private final List<String> headers = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final List<String> paths = new java.util.concurrent.CopyOnWriteArrayList<>();

        S3CheckpointStub(String outcome) {
            this.outcome = outcome;
        }

        void handle(com.sun.net.httpserver.HttpExchange exchange) throws IOException {
            String method = exchange.getRequestMethod();
            String query = exchange.getRequestURI().getQuery();
            paths.add(exchange.getRequestURI().toString());
            if ("GET".equals(method) && query != null) {
                DeltaLakeFileIOWriteTest.sendEmptyListing(exchange);
            } else if ("POST".equals(method) && query != null && query.startsWith("uploads")) {
                DeltaLakeFileIOWriteTest.sendXml(exchange, 200,
                        "<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>");
            } else if ("PUT".equals(method) && query != null && query.contains("partNumber=")) {
                exchange.getRequestBody().transferTo(OutputStream.nullOutputStream());
                parts.incrementAndGet();
                exchange.getResponseHeaders().add("ETag", "\"part\"");
                exchange.sendResponseHeaders(200, -1);
                partUploaded.countDown();
            } else if ("DELETE".equals(method) && query != null && query.contains("uploadId=")) {
                aborts.incrementAndGet();
                exchange.sendResponseHeaders(204, -1);
            } else if (("PUT".equals(method) && query == null)
                    || ("POST".equals(method) && query != null && query.contains("uploadId="))) {
                exchange.getRequestBody().transferTo(OutputStream.nullOutputStream());
                boolean complete = "POST".equals(method);
                (complete ? completes : puts).incrementAndGet();
                String condition = exchange.getRequestHeaders().getFirst("If-None-Match");
                headers.add(condition == null ? "missing" : condition);
                if (outcome.endsWith("success")) {
                    visible.set("winner");
                    successful.incrementAndGet();
                    exchange.getResponseHeaders().add("ETag", "\"checkpoint\"");
                    if (complete) {
                        DeltaLakeFileIOWriteTest.sendXml(exchange, 200, "<CompleteMultipartUploadResult>"
                                + "<Bucket>warehouse</Bucket><Key>_delta_log/checkpoint.parquet</Key>"
                                + "<ETag>\"checkpoint\"</ETag></CompleteMultipartUploadResult>");
                    } else {
                        exchange.sendResponseHeaders(200, -1);
                    }
                } else {
                    int status = outcome.endsWith("412") ? 412 : 409;
                    String code = status == 412 ? "PreconditionFailed" : outcome.endsWith("other409")
                            ? "BucketAlreadyExists" : "ConditionalRequestConflict";
                    DeltaLakeFileIOWriteTest.sendXml(exchange, status,
                            "<Error><Code>" + code + "</Code><Message>collision</Message></Error>");
                }
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
        }
    }

    private Set<String> activeFiles(DeltaLakeRuntime reader) throws Exception {
        var snapshot = TableManager.loadSnapshot(location).build(reader.engine);
        Set<String> result = new HashSet<>();
        try (CloseableIterator<Row> rows = DeltaLakeScanFiles.open(snapshot, reader.engine, false, Optional.empty())) {
            while (rows.hasNext()) {
                result.add(new org.apache.hadoop.fs.Path(DeltaKernelCompat.fileStatus(rows.next()).getPath()).getName());
            }
        }
        return result;
    }
}
