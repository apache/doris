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

import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.foundation.util.SerializationUtils;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.DeleteOrphanFiles.PrefixMismatchMode;
import org.apache.iceberg.actions.FileURI;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.util.FileSystemWalker;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** Invocation-local implementation of the Iceberg 1.11 Spark orphan-file matching algorithm. */
final class IcebergOrphanFiles {
    private static final Logger LOG = LogManager.getLogger(IcebergOrphanFiles.class);
    private static final int DELETE_GROUP_SIZE = 100_000;
    static final int MAX_DELETE_WORKERS = 16;
    private static final long DELETE_QUEUE_WAIT_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final long CANCEL_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final ThreadPoolExecutor DELETE_EXECUTOR = ThreadPoolManager.newDaemonFixedThreadPool(
            MAX_DELETE_WORKERS, 256, "iceberg-orphan-delete", true, new ThreadPoolExecutor.AbortPolicy());
    private static final int MAX_SAMPLE_SIZE = 20_000;
    private final Table table;
    private final Configuration conf;
    private final String location;
    private final long olderThan;
    private final Map<String, String> schemes;
    private final Map<String, String> authorities;
    private final PrefixMismatchMode mode;
    private final Runnable checkCancelled;
    private final ExecutionAuthenticator authenticator;
    private final java.nio.file.Path tempDirectory;

    IcebergOrphanFiles(Table table, Configuration conf, String location, long olderThan,
            Map<String, String> schemes, Map<String, String> authorities, PrefixMismatchMode mode,
            Runnable checkCancelled, ExecutionAuthenticator authenticator, java.nio.file.Path tempDirectory) {
        this.table = table;
        this.conf = conf;
        this.location = location;
        this.olderThan = olderThan;
        this.schemes = new HashMap<>(schemes);
        this.authorities = new HashMap<>(authorities);
        this.mode = mode;
        this.checkCancelled = checkCancelled;
        this.authenticator = authenticator;
        this.tempDirectory = tempDirectory;
    }

    List<List<String>> execute(Consumer<Consumer<String>> fileList, boolean prefixListing,
            boolean dryRun, boolean streamResults, Integer concurrency) throws IOException {
        checkCancelled.run();
        ValidationException.check(PropertyUtil.propertyAsBoolean(table.properties(), TableProperties.GC_ENABLED,
                        TableProperties.GC_ENABLED_DEFAULT),
                "Cannot delete orphan files: GC is disabled (deleting files may corrupt other tables)");
        boolean bulk = table.io() instanceof SupportsBulkOperations;
        if (concurrency != null && bulk) {
            LOG.warn("max_concurrent_deletes only works with FileIOs that do not support bulk deletes. "
                    + "The parameter is ignored for {}", table.io().getClass().getName());
        }
        try (Candidates candidates = new Candidates(tempDirectory)) {
            identify(fileList, prefixListing, candidates);
            // The complete source and all prefix conflicts have been checked before the first delete.
            checkCancelled.run();
            return delete(candidates, dryRun, streamResults, bulk, concurrency);
        }
    }

    private void identify(Consumer<Consumer<String>> fileList, boolean prefixListing, Candidates candidates)
            throws IOException {
        Map<String, Map<Pair<String, String>, Long>> references = references();
        Set<Pair<String, String>> conflicts = new LinkedHashSet<>();
        Consumer<String> actual = path -> {
            checkCancelled.run();
            FileURI file = uri(path);
            Map<Pair<String, String>, Long> matches = references.get(file.getPath());
            if (matches == null) {
                candidates.add(path);
                return;
            }
            // Match the upstream left outer join, including multiplicity. An anti join or a
            // global DISTINCT would change DELETE-mode output for mixed prefixes/duplicate rows.
            for (Map.Entry<Pair<String, String>, Long> match : matches.entrySet()) {
                Pair<String, String> prefix = match.getKey();
                FileURI valid = new FileURI(prefix.first(), prefix.second(), file.getPath(), null);
                boolean schemeMatches = valid.schemeMatch(file);
                boolean authorityMatches = valid.authorityMatch(file);
                if ((!schemeMatches || !authorityMatches) && mode == PrefixMismatchMode.DELETE) {
                    for (long i = 0; i < match.getValue(); i++) {
                        checkCancelled.run();
                        candidates.add(path);
                    }
                } else if (mode == PrefixMismatchMode.ERROR) {
                    if (!schemeMatches) {
                        conflicts.add(Pair.of(valid.getScheme(), file.getScheme()));
                    }
                    if (!authorityMatches) {
                        conflicts.add(Pair.of(valid.getAuthority(), file.getAuthority()));
                    }
                }
            }
        };
        if (fileList != null) {
            fileList.accept(actual);
        } else {
            listFiles(prefixListing, actual);
        }
        ValidationException.check(conflicts.isEmpty(), "Unable to determine whether certain files are orphan. "
                + "Metadata references files that match listed/provided files except for authority/scheme. "
                + "Configure equal_schemes/equal_authorities or prefix_mismatch_mode. Conflicting prefixes: %s",
                conflicts);
        candidates.finish();
    }

    Map<String, Map<Pair<String, String>, Long>> references() throws IOException {
        Map<String, Map<Pair<String, String>, Long>> references = new HashMap<>();
        Consumer<String> add = path -> {
            checkCancelled.run();
            FileURI file = uri(path);
            references.computeIfAbsent(file.getPath(), ignored -> new LinkedHashMap<>())
                    .merge(Pair.of(file.getScheme(), file.getAuthority()), 1L, Long::sum);
        };
        Set<String> readManifests = new HashSet<>();
        List<String> columns = Arrays.asList("file_path", "content");
        for (Snapshot snapshot : table.snapshots()) {
            checkCancelled.run();
            // Iceberg caches materialized manifests on the snapshot, including manifests shared
            // across history. A serializable snapshot copy keeps its manifest-list key or v1
            // embedded locations, while its transient manifest caches live for this iteration only.
            Snapshot scanSnapshot = SerializationUtils.clone(snapshot);
            for (ManifestFile manifest : scanSnapshot.allManifests(table.io())) {
                // Spark manifestDS keeps each ALL_MANIFESTS row, whereas contentFileDS reads
                // each manifest path only once. Preserve both rules, including their duplicates.
                add.accept(manifest.path());
                if (readManifests.add(manifest.path())) {
                    try (CloseableIterable<? extends ContentFile<?>> files = manifest.content() == ManifestContent.DATA
                            ? ManifestFiles.read(manifest, table.io(), table.specs()).select(columns)
                            : ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs()).select(columns)) {
                        for (ContentFile<?> file : files) {
                            add.accept(file.location());
                        }
                    }
                }
            }
        }
        ReachableFileUtil.manifestListLocations(table).forEach(add);
        ReachableFileUtil.metadataFileLocations(table, false).forEach(add);
        add.accept(ReachableFileUtil.versionHintLocation(table));
        ReachableFileUtil.statisticsFilesLocations(table).forEach(add);
        return references;
    }

    private FileURI uri(String path) {
        // Hadoop Path is also used by Spark's ToFileURI; keep the original path for output/deletion.
        java.net.URI uri = new Path(path).toUri();
        return new FileURI(schemes.getOrDefault(uri.getScheme(), uri.getScheme()),
                authorities.getOrDefault(uri.getAuthority(), uri.getAuthority()), uri.getPath(), path);
    }

    private void listFiles(boolean prefixListing, Consumer<String> actual) {
        if (prefixListing) {
            ValidationException.check(table.io() instanceof SupportsPrefixOperations,
                    "Cannot use prefix listing with FileIO %s which does not support prefix operations",
                    table.io().getClass().getName());
            FileSystemWalker.listDirRecursivelyWithFileIO((SupportsPrefixOperations) table.io(), location,
                    table.specs(), info -> {
                        checkCancelled.run();
                        return info.createdAtMillis() < olderThan;
                    }, actual);
        } else {
            Predicate<FileStatus> older = file -> {
                checkCancelled.run();
                return file.getModificationTime() < olderThan;
            };
            List<String> pending = new ArrayList<>();
            FileSystemWalker.listDirRecursivelyWithHadoop(location, table.specs(), older, conf, 3, 10,
                    dir -> {
                        checkCancelled.run();
                        pending.add(dir);
                    }, actual);
            for (String dir : pending) {
                checkCancelled.run();
                List<String> tooDeep = new ArrayList<>();
                FileSystemWalker.listDirRecursivelyWithHadoop(dir, table.specs(), older, conf, 2000,
                        Integer.MAX_VALUE, tooDeep::add, actual);
                ValidationException.check(tooDeep.isEmpty(), "Could not list sub directories, "
                        + "reached maximum depth: 2000");
            }
        }
    }

    private List<List<String>> delete(Candidates candidates, boolean dryRun, boolean stream,
            boolean bulk, Integer concurrency) throws IOException {
        List<List<String>> result = new ArrayList<>();
        // Like Spark collectAsList, materialize a non-streaming result before any deletion.
        if (!stream) {
            try (DataInputStream input = candidates.open()) {
                for (long i = 0; i < candidates.count; i++) {
                    checkCancelled.run();
                    result.add(Collections.singletonList(Candidates.read(input)));
                }
            }
        }
        int workers = concurrency == null || bulk || dryRun ? 1 : Math.min(concurrency, MAX_DELETE_WORKERS);
        int groupSize = workers > 1 ? workers : DELETE_GROUP_SIZE;
        try (DataInputStream input = candidates.open()) {
            long remaining = candidates.count;
            while (remaining > 0) {
                checkCancelled.run();
                int size = (int) Math.min(remaining, groupSize);
                List<String> paths = new ArrayList<>(size);
                for (int i = 0; i < size; i++) {
                    checkCancelled.run();
                    String path = Candidates.read(input);
                    paths.add(path);
                    if (stream && result.size() < MAX_SAMPLE_SIZE) {
                        result.add(Collections.singletonList(path));
                    }
                }
                checkCancelled.run();
                if (!dryRun) {
                    if (bulk) {
                        try {
                            ((SupportsBulkOperations) table.io()).deleteFiles(paths);
                        } catch (BulkDeletionFailureException e) {
                            LOG.warn("Deleted only {} of {} orphan candidates using bulk deletes",
                                    paths.size() - e.numberFailedObjects(), paths.size(), e);
                        }
                    } else if (workers > 1) {
                        deleteConcurrently(paths, DELETE_EXECUTOR);
                    } else {
                        paths.forEach(this::deleteFile);
                    }
                }
                checkCancelled.run();
                remaining -= size;
            }
        }
        LOG.info("Identified {} orphan candidates (dry_run={}, stream_results={})",
                candidates.count, dryRun, stream);
        return result;
    }

    void deleteConcurrently(List<String> paths, ThreadPoolExecutor executor) {
        Executor submission = task -> submitDelete(executor, task);
        try (DeleteBatch batch = new DeleteBatch()) {
            for (String path : paths) {
                checkCancelled.run();
                batch.submit(() -> deleteFile(path), submission);
            }
        }
    }

    private void submitDelete(ThreadPoolExecutor executor, Runnable task) {
        try {
            executor.execute(task);
        } catch (RejectedExecutionException full) {
            // The fixed pool normally enqueues immediately. Under contention, wait for space
            // in short intervals so KILL or the statement deadline can stop this invocation.
            long waitUntil = System.nanoTime() + DELETE_QUEUE_WAIT_NANOS;
            try {
                while (true) {
                    checkCancelled.run();
                    long remaining = waitUntil - System.nanoTime();
                    if (remaining <= 0 || executor.isShutdown()) {
                        throw full;
                    }
                    if (executor.getQueue().offer(task, Math.min(remaining, CANCEL_CHECK_NANOS),
                            TimeUnit.NANOSECONDS)) {
                        return;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                checkCancelled.run();
                throw new IllegalStateException("Interrupted while waiting to submit an orphan file delete", e);
            }
        }
    }

    /** Keep the lease alive until every accepted delete finishes, also when submission fails. */
    private static final class DeleteBatch implements AutoCloseable {
        private final List<CompletableFuture<Void>> deletes = new ArrayList<>();

        private void submit(Runnable task, Executor executor) {
            deletes.add(CompletableFuture.runAsync(task, executor));
        }

        @Override
        public void close() {
            CompletableFuture.allOf(deletes.toArray(new CompletableFuture<?>[0])).join();
        }
    }

    private void deleteFile(String path) {
        checkCancelled.run();
        try {
            authenticator.execute(() -> {
                checkCancelled.run();
                table.io().deleteFile(path);
                return null;
            });
        } catch (Exception e) {
            LOG.warn("Failed to delete orphan file: {}", path, e);
        }
    }

    /** A private, single-invocation spool; no catalog entry or persistent job state is created. */
    private static final class Candidates implements AutoCloseable {
        private final java.nio.file.Path file;
        private DataOutputStream output;
        private long count;

        private Candidates(java.nio.file.Path directory) throws IOException {
            Files.createDirectories(directory);
            file = Files.createTempFile(directory, "iceberg-orphans-", ".bin");
            try {
                output = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(file)));
            } catch (IOException e) {
                Files.deleteIfExists(file);
                throw e;
            }
        }

        private void add(String path) {
            try {
                byte[] bytes = path.getBytes(StandardCharsets.UTF_8);
                output.writeInt(bytes.length);
                output.write(bytes);
                count++;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private void finish() throws IOException {
            output.close();
            output = null;
        }

        private DataInputStream open() throws IOException {
            return new DataInputStream(new BufferedInputStream(Files.newInputStream(file)));
        }

        private static String read(DataInputStream input) throws IOException {
            byte[] bytes = new byte[input.readInt()];
            input.readFully(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        }

        @Override
        public void close() throws IOException {
            try {
                if (output != null) {
                    output.close();
                }
            } finally {
                Files.deleteIfExists(file);
            }
        }
    }
}
