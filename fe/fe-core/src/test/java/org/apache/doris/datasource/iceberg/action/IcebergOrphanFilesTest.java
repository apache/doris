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

package org.apache.doris.datasource.iceberg.action;

import org.apache.doris.common.security.authentication.ExecutionAuthenticator;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.ManifestListFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.actions.DeleteOrphanFiles.PrefixMismatchMode;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class IcebergOrphanFilesTest {
    private static final String ROOT = "s3://bucket/table";
    private static final long CUTOFF = 1_700_000_000_000L;
    private static final ExecutionAuthenticator AUTH = new ExecutionAuthenticator() {};
    @TempDir
    Path directory;

    private IcebergOrphanFiles operation(Table table, PrefixMismatchMode mode, Runnable cancellation,
            Map<String, String> authorities, ExecutionAuthenticator auth) {
        Map<String, String> schemes = new HashMap<>();
        schemes.put("s3a", "s3");
        schemes.put("s3n", "s3");
        return new IcebergOrphanFiles(table, new Configuration(), table.location(), CUTOFF,
                schemes, authorities, mode, cancellation, auth, directory.resolve("spool"));
    }

    private IcebergOrphanFiles operation(Table table, PrefixMismatchMode mode) {
        return operation(table, mode, () -> { }, Collections.emptyMap(), AUTH);
    }

    private Table table(FileIO io, String... referencedPaths) {
        Table table = Mockito.mock(Table.class, Mockito.withSettings().extraInterfaces(HasTableOperations.class));
        TableOperations ops = Mockito.mock(TableOperations.class);
        TableMetadata metadata = Mockito.mock(TableMetadata.class);
        Mockito.when(((HasTableOperations) table).operations()).thenReturn(ops);
        Mockito.when(ops.current()).thenReturn(metadata);
        Mockito.when(metadata.metadataFileLocation()).thenReturn(ROOT + "/metadata/v1.metadata.json");
        Mockito.when(metadata.previousFiles()).thenReturn(Collections.emptyList());
        Mockito.when(table.location()).thenReturn(ROOT);
        Mockito.when(table.io()).thenReturn(io);
        Mockito.when(table.properties()).thenReturn(Collections.emptyMap());
        Mockito.when(table.specs()).thenReturn(Collections.singletonMap(0, PartitionSpec.unpartitioned()));
        Mockito.when(table.snapshots()).thenReturn(Collections.emptyList());
        Mockito.when(table.partitionStatisticsFiles()).thenReturn(Collections.emptyList());
        List<StatisticsFile> stats = Arrays.stream(referencedPaths)
                .map(path -> new GenericStatisticsFile(1, path, 1, 1, Collections.emptyList()))
                .collect(Collectors.toList());
        Mockito.when(table.statisticsFiles()).thenReturn(stats);
        return table;
    }

    private Consumer<Consumer<String>> paths(String... paths) {
        return consumer -> Arrays.asList(paths).forEach(consumer);
    }

    private void assertSpoolRemoved() throws IOException {
        try (Stream<Path> files = Files.list(directory.resolve("spool"))) {
            Assertions.assertEquals(0, files.count());
        }
    }

    @Test
    void hadoopListingProtectsRetainedSnapshotsMetadataDeletesAndStatistics() throws Exception {
        Path root = directory.resolve("table");
        Table table = new HadoopTables(new Configuration()).create(
                new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                PartitionSpec.unpartitioned(), Collections.singletonMap("format-version", "2"), root.toString());
        Path data = Files.createDirectories(root.resolve("data"));
        Path historical = Files.write(data.resolve("historical.parquet"), new byte[] {1});
        Path current = Files.write(data.resolve("current.parquet"), new byte[] {1});
        DataFile oldFile = dataFile(table, historical);
        table.newAppend().appendFile(oldFile).commit();
        long oldSnapshot = table.currentSnapshot().snapshotId();
        table.newAppend().appendFile(dataFile(table, current)).commit();
        table.newDelete().deleteFile(oldFile).commit();
        table.manageSnapshots().createBranch("retained", oldSnapshot).createTag("tag", oldSnapshot).commit();
        Path equality = Files.write(data.resolve("equality.parquet"), new byte[] {1});
        Path position = Files.write(data.resolve("position.parquet"), new byte[] {1});
        table.newRowDelta()
                .addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofEqualityDeletes(1)
                        .withPath(equality.toString()).withFileSizeInBytes(1).withRecordCount(1).build())
                .addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                        .withPath(position.toString()).withFileSizeInBytes(1).withRecordCount(1).build()).commit();
        long snapshot = table.currentSnapshot().snapshotId();
        Path stats = Files.write(root.resolve("metadata/stats.puffin"), new byte[] {1});
        Path partitionStats = Files.write(root.resolve("metadata/partition-stats.parquet"), new byte[] {1});
        table.updateStatistics().setStatistics(new GenericStatisticsFile(snapshot, stats.toString(), 1, 1,
                Collections.emptyList())).commit();
        table.updatePartitionStatistics().setPartitionStatistics(
                ImmutableGenericPartitionStatisticsFile.builder().snapshotId(snapshot)
                        .path(partitionStats.toString()).fileSizeInBytes(1).build()).commit();
        Path orphan = Files.write(data.resolve("aborted.parquet"), new byte[] {1});
        Path hidden = Files.write(data.resolve("_SUCCESS"), new byte[] {1});
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                Files.setLastModifiedTime(file, FileTime.fromMillis(CUTOFF - 1));
            }
        }
        Path boundary = Files.write(data.resolve("boundary.parquet"), new byte[] {1});
        Files.setLastModifiedTime(boundary, FileTime.fromMillis(CUTOFF));
        Path recent = Files.write(data.resolve("recent.parquet"), new byte[] {1});
        List<List<String>> result = operation(table, PrefixMismatchMode.ERROR).execute(null, false, true, false, null);
        Assertions.assertEquals(Collections.singletonList(Collections.singletonList(new org.apache.hadoop.fs.Path(
                orphan.toUri()).toString())), result);
        Assertions.assertTrue(Files.exists(orphan));
        Assertions.assertEquals(result, operation(table, PrefixMismatchMode.ERROR).execute(null, false, false, false, 2));
        Assertions.assertFalse(Files.exists(orphan));
        for (Path protectedPath : Arrays.asList(historical, current, equality, position, stats, partitionStats,
                hidden, boundary, recent, root.resolve("metadata/version-hint.text"))) {
            Assertions.assertTrue(Files.exists(protectedPath), protectedPath.toString());
        }
        assertSpoolRemoved();
    }

    private DataFile dataFile(Table table, Path path) {
        return DataFiles.builder(table.spec()).withPath(path.toString()).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(1).withRecordCount(1).build();
    }

    @Test
    void protectsThePhysicalFileContainingAV3DeletionVector() throws Exception {
        Path root = directory.resolve("v3");
        Table table = new HadoopTables(new Configuration()).create(
                new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                PartitionSpec.unpartitioned(), Collections.singletonMap("format-version", "3"), root.toString());
        Path data = Files.write(root.resolve("data.parquet"), new byte[] {1});
        table.newAppend().appendFile(dataFile(table, data)).commit();
        Path vector = Files.write(root.resolve("vectors.puffin"), new byte[] {1});
        DeleteFile dv = FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes().withPath(vector.toString())
                .withFormat(FileFormat.PUFFIN).withFileSizeInBytes(1).withRecordCount(1)
                .withReferencedDataFile(data.toString()).withContentOffset(0).withContentSizeInBytes(1).build();
        table.newRowDelta().addDeletes(dv).commit();
        Assertions.assertTrue(operation(table, PrefixMismatchMode.ERROR)
                .execute(paths(vector.toString()), false, false, false, null).isEmpty());
        Assertions.assertTrue(Files.exists(vector));
    }

    @Test
    void preservesAliasesOriginalPathsAndDuplicateInput() throws Exception {
        FileIO io = Mockito.mock(FileIO.class);
        Table table = table(io, ROOT + "/live", "/table/no-prefix");
        String orphan = ROOT + "/space and #hash%20.parquet";
        List<List<String>> result = operation(table, PrefixMismatchMode.ERROR).execute(
                paths("s3a://bucket/table/live", "hdfs://nn/table/no-prefix", orphan, orphan),
                false, true, false, null);
        Assertions.assertEquals(Arrays.asList(Collections.singletonList(orphan), Collections.singletonList(orphan)), result);
        Mockito.verify(io, Mockito.never()).deleteFile(ArgumentMatchers.any(String.class));
    }

    @Test
    void checksAllConflictsBeforeDeletionAndReleasesTemporaryResults() throws Exception {
        FileIO io = Mockito.mock(FileIO.class);
        Table table = table(io, "s3://old-bucket/table/live");
        Assertions.assertThrows(ValidationException.class, () -> operation(table, PrefixMismatchMode.ERROR)
                .execute(paths(ROOT + "/orphan", ROOT + "/live"), false, false, false, null));
        Mockito.verify(io, Mockito.never()).deleteFile(ArgumentMatchers.any(String.class));
        assertSpoolRemoved();
        Assertions.assertTrue(operation(table, PrefixMismatchMode.IGNORE)
                .execute(paths(ROOT + "/live"), false, true, false, null).isEmpty());
        Map<String, String> authorities = Collections.singletonMap("old-bucket", "bucket");
        Assertions.assertTrue(operation(table, PrefixMismatchMode.ERROR, () -> { }, authorities, AUTH)
                .execute(paths(ROOT + "/live"), false, false, false, null).isEmpty());
    }

    @Test
    void countsTheSameManifestAcrossSnapshotsWithoutRetainingCopies() throws Exception {
        Path root = directory.resolve("manifests");
        Table table = new HadoopTables(new Configuration()).create(
                new Schema(Types.NestedField.required(1, "id", Types.LongType.get())), root.toUri().toString());
        table.newFastAppend().appendFile(dataFile(table, root.resolve("first.parquet"))).commit();
        String manifest = table.currentSnapshot().allManifests(table.io()).get(0).path();
        int snapshots = 8;
        for (int i = 1; i < snapshots; i++) {
            table.newFastAppend().appendFile(dataFile(table, root.resolve("data-" + i + ".parquet"))).commit();
        }
        String path = new org.apache.hadoop.fs.Path(manifest).toUri().getPath();
        // Reload the metadata so that none of the retained snapshots has been warmed by append.
        Table retained = new HadoopTables(new Configuration()).load(root.toUri().toString());
        IcebergOrphanFiles operation = operation(retained, PrefixMismatchMode.DELETE);
        Map<Pair<String, String>, Long> prefixes = operation.references().get(path);
        Assertions.assertEquals(Collections.singletonMap(Pair.of("file", null), (long) snapshots), prefixes);
        String otherPrefix = "hdfs://other" + path;
        List<List<String>> result = operation.execute(paths(otherPrefix, otherPrefix), false, true, false, null);
        Assertions.assertEquals(Collections.nCopies(2 * snapshots, Collections.singletonList(otherPrefix)), result);

        // If the action populated these snapshots' SDK caches, these reads would bypass FileIO.
        FileIO recording = Mockito.mock(FileIO.class, AdditionalAnswers.delegatesTo(retained.io()));
        for (Snapshot snapshot : retained.snapshots()) {
            Assertions.assertFalse(snapshot.allManifests(recording).isEmpty());
        }
        Mockito.verify(recording, Mockito.times(snapshots)).newInputFile(ArgumentMatchers.any(ManifestListFile.class));
    }

    @Test
    void embeddedV1ManifestsKeepTheirFilesReachableWithoutWarmingTheRetainedSnapshot() throws Exception {
        Path root = directory.resolve("v1");
        Table source = new HadoopTables(new Configuration()).create(
                new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                PartitionSpec.unpartitioned(), Collections.singletonMap("format-version", "1"), root.toString());
        Path data = root.resolve("data.parquet");
        source.newAppend().appendFile(dataFile(source, data)).commit();
        String manifest = source.currentSnapshot().allManifests(source.io()).get(0).path();
        Snapshot embedded = SnapshotParser.fromJson("{\"snapshot-id\":" + source.currentSnapshot().snapshotId()
                + ",\"timestamp-ms\":1,\"manifests\":[\"" + manifest + "\"]}");
        Table retained = table(source.io());
        Mockito.when(retained.snapshots()).thenReturn(Collections.singletonList(embedded));

        Assertions.assertTrue(operation(retained, PrefixMismatchMode.ERROR)
                .execute(paths(manifest, data.toString()), false, true, false, null).isEmpty());
        FileIO recording = Mockito.mock(FileIO.class, AdditionalAnswers.delegatesTo(source.io()));
        Assertions.assertEquals(manifest, embedded.allManifests(recording).get(0).path());
        Mockito.verify(recording, Mockito.atLeastOnce()).newInputFile(manifest);
    }

    @Test
    void encryptedManifestListPassesTheSnapshotKeyToTheTableFileIO() {
        String location = ROOT + "/metadata/encrypted.avro";
        Snapshot encrypted = SnapshotParser.fromJson("{\"snapshot-id\":1,\"timestamp-ms\":1,\"manifest-list\":\""
                + location + "\",\"key-id\":\"catalog-key\"}");
        FileIO io = Mockito.mock(FileIO.class);
        IllegalStateException unavailable = new IllegalStateException("key unavailable");
        Mockito.when(io.newInputFile(ArgumentMatchers.any(ManifestListFile.class))).thenThrow(unavailable);
        Table retained = table(io);
        Mockito.when(retained.snapshots()).thenReturn(Collections.singletonList(encrypted));
        Assertions.assertSame(unavailable, Assertions.assertThrows(IllegalStateException.class,
                () -> operation(retained, PrefixMismatchMode.ERROR).references()));

        ArgumentCaptor<ManifestListFile> requested = ArgumentCaptor.forClass(ManifestListFile.class);
        Mockito.verify(io).newInputFile(requested.capture());
        Assertions.assertEquals(location, requested.getValue().location());
        Assertions.assertEquals("catalog-key", requested.getValue().encryptionKeyID());
    }

    @Test
    void deleteModeKeepsTheUpstreamJoinMultiplicityEvenWhenAnotherPrefixMatches() throws Exception {
        String path = ROOT + "/data";
        Table table = table(Mockito.mock(FileIO.class), path, "s3://other/table/data", "s3://other/table/data");
        List<List<String>> result = operation(table, PrefixMismatchMode.DELETE)
                .execute(paths(path, path), false, true, false, null);
        Assertions.assertEquals(4, result.size());
        result.forEach(row -> Assertions.assertEquals(path, row.get(0)));
    }

    @Test
    void sourceFailureAndGcDisabledNeverDelete() throws Exception {
        FileIO io = Mockito.mock(FileIO.class);
        Table table = table(io);
        Assertions.assertThrows(IllegalStateException.class, () -> operation(table, PrefixMismatchMode.ERROR)
                .execute(consumer -> {
                    consumer.accept(ROOT + "/orphan");
                    throw new IllegalStateException("listing failed");
                }, false, false, true, null));
        Mockito.verify(io, Mockito.never()).deleteFile(ArgumentMatchers.any(String.class));
        assertSpoolRemoved();
        Mockito.when(table.properties()).thenReturn(Collections.singletonMap("gc.enabled", "false"));
        Assertions.assertThrows(ValidationException.class, () -> operation(table, PrefixMismatchMode.ERROR)
                .execute(paths(ROOT + "/orphan"), false, true, true, null));
    }

    @Test
    void prefixListingUsesStrictCutoffAndFileListTakesPrecedence() throws Exception {
        FileIO io = Mockito.mock(FileIO.class, Mockito.withSettings().extraInterfaces(SupportsPrefixOperations.class));
        Table table = table(io);
        Mockito.when(((SupportsPrefixOperations) io).listPrefix(ROOT + "/")).thenReturn(Arrays.asList(
                new FileInfo(ROOT + "/old", 1, CUTOFF - 1), new FileInfo(ROOT + "/equal", 1, CUTOFF),
                new FileInfo(ROOT + "/_hidden", 1, CUTOFF - 1)));
        Assertions.assertEquals(Collections.singletonList(Collections.singletonList(ROOT + "/old")),
                operation(table, PrefixMismatchMode.ERROR).execute(null, true, true, false, null));
        Table unsupported = table(Mockito.mock(FileIO.class));
        Assertions.assertThrows(ValidationException.class, () -> operation(unsupported, PrefixMismatchMode.ERROR)
                .execute(null, true, true, false, null));
        Assertions.assertEquals(1, operation(unsupported, PrefixMismatchMode.ERROR)
                .execute(paths(ROOT + "/old"), true, true, false, null).size());
    }

    @Test
    void streamingSamples20000ButDeletesAll30000AndBulkIgnoresConcurrency() throws Exception {
        FileIO io = Mockito.mock(FileIO.class, Mockito.withSettings().extraInterfaces(SupportsBulkOperations.class));
        AtomicInteger deleted = new AtomicInteger();
        Mockito.doAnswer(invocation -> {
            ((Iterable<String>) invocation.getArgument(0)).forEach(path -> deleted.incrementAndGet());
            return null;
        }).when((SupportsBulkOperations) io).deleteFiles(ArgumentMatchers.any());
        Consumer<Consumer<String>> input = consumer -> {
            for (int i = 0; i < 30_000; i++) {
                consumer.accept(ROOT + "/orphan-" + i);
            }
        };
        List<List<String>> result = operation(table(io), PrefixMismatchMode.ERROR)
                .execute(input, false, false, true, Integer.MAX_VALUE);
        Assertions.assertEquals(20_000, result.size());
        Assertions.assertEquals(30_000, deleted.get());
        Assertions.assertEquals(30_000, operation(table(io), PrefixMismatchMode.ERROR)
                .execute(input, false, true, false, null).size());
        assertSpoolRemoved();
    }

    @Test
    void nonBulkDeletesRespectTheRequestedAndFrontendWorkerLimits() throws Exception {
        int limit = IcebergOrphanFiles.MAX_DELETE_WORKERS;
        int pathCount = 2 * limit + 1;
        String[] input = new String[pathCount];
        for (int i = 0; i < input.length; i++) {
            input[i] = ROOT + "/orphan-" + i;
        }
        for (Integer requested : Arrays.asList(null, 1, 2, Integer.MAX_VALUE)) {
            int expected = requested == null ? 1 : Math.min(requested, limit);
            CountDownLatch firstWave = new CountDownLatch(expected);
            AtomicInteger active = new AtomicInteger();
            AtomicInteger peak = new AtomicInteger();
            Set<Thread> threads = ConcurrentHashMap.newKeySet();
            FileIO io = Mockito.mock(FileIO.class);
            Mockito.doAnswer(invocation -> {
                threads.add(Thread.currentThread());
                peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                firstWave.countDown();
                try {
                    Assertions.assertTrue(firstWave.await(10, TimeUnit.SECONDS));
                } finally {
                    active.decrementAndGet();
                }
                return null;
            }).when(io).deleteFile(ArgumentMatchers.any(String.class));

            List<List<String>> result = operation(table(io), PrefixMismatchMode.ERROR)
                    .execute(paths(input), false, false, false, requested);
            Assertions.assertEquals(pathCount, result.size());
            Mockito.verify(io, Mockito.times(pathCount)).deleteFile(ArgumentMatchers.any(String.class));
            Assertions.assertEquals(expected, peak.get());
            Assertions.assertTrue(threads.size() <= limit);
            if (expected == 1) {
                Assertions.assertEquals(Collections.singleton(Thread.currentThread()), threads);
            }
        }
    }

    private ThreadPoolExecutor singleDeleteWorker(CountDownLatch full) {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1),
                (task, executor) -> {
                    full.countDown();
                    throw new RejectedExecutionException("queue full");
                });
    }

    @Test
    void waitingForTheFirstDeleteHonorsCancellationDeadlineAndInterruption() throws Exception {
        for (String signal : Arrays.asList("kill", "deadline", "interrupt", "capacity")) {
            CountDownLatch full = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            ThreadPoolExecutor pool = singleDeleteWorker(full);
            AtomicBoolean killed = new AtomicBoolean();
            AtomicLong deadline = new AtomicLong(Long.MAX_VALUE);
            FileIO io = Mockito.mock(FileIO.class);
            Runnable check = () -> {
                if (killed.get()) {
                    throw new IllegalStateException("kill");
                }
                if (System.nanoTime() >= deadline.get()) {
                    throw new IllegalStateException("deadline");
                }
                if (Thread.currentThread().isInterrupted()) {
                    throw new IllegalStateException("interrupt");
                }
            };
            IcebergOrphanFiles operation = operation(table(io), PrefixMismatchMode.ERROR,
                    check, Collections.emptyMap(), AUTH);
            FutureTask<Void> submit = new FutureTask<>(() -> {
                try {
                    operation.deleteConcurrently(Collections.singletonList(ROOT + "/orphan"), pool);
                } finally {
                    if ("interrupt".equals(signal)) {
                        Assertions.assertTrue(Thread.currentThread().isInterrupted());
                    }
                }
                return null;
            });
            Thread caller = new Thread(submit);
            try {
                pool.submit(() -> {
                    release.await();
                    return null;
                });
                pool.execute(() -> { });
                caller.start();
                Assertions.assertTrue(full.await(5, TimeUnit.SECONDS));
                switch (signal) {
                    case "kill":
                        killed.set(true);
                        break;
                    case "deadline":
                        deadline.set(System.nanoTime());
                        break;
                    case "interrupt":
                        caller.interrupt();
                        break;
                    default:
                        release.countDown();
                        submit.get(5, TimeUnit.SECONDS);
                        Mockito.verify(io).deleteFile(ROOT + "/orphan");
                        continue;
                }
                ExecutionException error = Assertions.assertThrows(ExecutionException.class,
                        () -> submit.get(5, TimeUnit.SECONDS));
                Assertions.assertEquals(signal, error.getCause().getMessage());
                Mockito.verify(io, Mockito.never()).deleteFile(ArgumentMatchers.any(String.class));
            } finally {
                release.countDown();
                pool.shutdownNow();
                caller.join(5000);
            }
        }
    }

    @Test
    void failedSubmissionDrainsAcceptedIoAndPreservesItsCancellationReason() throws Exception {
        CountDownLatch full = new CountDownLatch(1);
        CountDownLatch inFileIo = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch submissionStopped = new CountDownLatch(1);
        ThreadPoolExecutor pool = singleDeleteWorker(full);
        FileIO io = Mockito.mock(FileIO.class);
        Mockito.doAnswer(invocation -> {
            inFileIo.countDown();
            Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
            return null;
        }).when(io).deleteFile(ROOT + "/first");
        AtomicBoolean killed = new AtomicBoolean();
        AtomicReference<Thread> submitThread = new AtomicReference<>();
        IllegalStateException primary = new IllegalStateException("cancelled submit");
        IllegalStateException worker = new IllegalStateException("cancelled queued worker");
        IcebergOrphanFiles operation = operation(table(io), PrefixMismatchMode.ERROR, () -> {
            if (killed.get()) {
                if (Thread.currentThread() == submitThread.get()) {
                    submissionStopped.countDown();
                    throw primary;
                }
                throw worker;
            }
        }, Collections.emptyMap(), AUTH);
        FutureTask<Void> submit = new FutureTask<>(() -> {
            submitThread.set(Thread.currentThread());
            operation.deleteConcurrently(Arrays.asList(ROOT + "/first", ROOT + "/queued", ROOT + "/waiting"), pool);
            return null;
        });
        Thread caller = new Thread(submit);
        try {
            caller.start();
            Assertions.assertTrue(inFileIo.await(5, TimeUnit.SECONDS));
            Assertions.assertTrue(full.await(5, TimeUnit.SECONDS));
            killed.set(true);
            Assertions.assertTrue(submissionStopped.await(5, TimeUnit.SECONDS));
            Assertions.assertFalse(submit.isDone());
            release.countDown();
            ExecutionException error = Assertions.assertThrows(ExecutionException.class,
                    () -> submit.get(5, TimeUnit.SECONDS));
            Assertions.assertSame(primary, error.getCause());
            Assertions.assertEquals(1, primary.getSuppressed().length);
            Assertions.assertSame(worker, primary.getSuppressed()[0].getCause());
            Mockito.verify(io, Mockito.never()).deleteFile(ROOT + "/queued");
            Mockito.verify(io, Mockito.never()).deleteFile(ROOT + "/waiting");
        } finally {
            release.countDown();
            pool.shutdownNow();
            caller.join(5000);
        }
    }

    @Test
    void deletionFailuresReturnCandidatesButUnexpectedBulkFailurePropagates() throws Exception {
        FileIO single = Mockito.mock(FileIO.class);
        Mockito.doThrow(new RuntimeException("single failure")).when(single).deleteFile(ROOT + "/a");
        AtomicInteger authenticated = new AtomicInteger();
        ExecutionAuthenticator auth = new ExecutionAuthenticator() {
            @Override
            public <T> T execute(Callable<T> task) throws Exception {
                authenticated.incrementAndGet();
                return task.call();
            }
        };
        Assertions.assertEquals(2, operation(table(single), PrefixMismatchMode.ERROR, () -> { }, Collections.emptyMap(), auth)
                .execute(paths(ROOT + "/a", ROOT + "/b"), false, false, false, 2).size());
        Assertions.assertEquals(2, authenticated.get());
        Mockito.verify(single).deleteFile(ROOT + "/b");
        FileIO bulk = Mockito.mock(FileIO.class, Mockito.withSettings().extraInterfaces(SupportsBulkOperations.class));
        Mockito.doThrow(new BulkDeletionFailureException(1)).when((SupportsBulkOperations) bulk).deleteFiles(ArgumentMatchers.any());
        Assertions.assertEquals(2, operation(table(bulk), PrefixMismatchMode.ERROR)
                .execute(paths(ROOT + "/a", ROOT + "/b"), false, false, false, null).size());
        Mockito.doThrow(new IllegalStateException("unexpected bulk failure")).when((SupportsBulkOperations) bulk)
                .deleteFiles(ArgumentMatchers.any());
        Assertions.assertThrows(IllegalStateException.class, () -> operation(table(bulk), PrefixMismatchMode.ERROR)
                .execute(paths(ROOT + "/a"), false, false, false, null));
        assertSpoolRemoved();
    }

    @Test
    void cancellationStopsFurtherDeletesAndCleansSpool() throws Exception {
        FileIO io = Mockito.mock(FileIO.class);
        AtomicBoolean cancelled = new AtomicBoolean();
        Mockito.doAnswer(invocation -> {
            cancelled.set(true);
            return null;
        }).when(io).deleteFile(ROOT + "/a");
        Runnable cancellation = () -> {
            if (cancelled.get()) {
                throw new IllegalStateException("cancelled");
            }
        };
        Assertions.assertThrows(IllegalStateException.class, () -> operation(table(io), PrefixMismatchMode.ERROR,
                cancellation, Collections.emptyMap(), AUTH)
                .execute(paths(ROOT + "/a", ROOT + "/b"), false, false, true, null));
        Mockito.verify(io).deleteFile(ROOT + "/a");
        Mockito.verify(io, Mockito.never()).deleteFile(ROOT + "/b");
        assertSpoolRemoved();
    }
}
