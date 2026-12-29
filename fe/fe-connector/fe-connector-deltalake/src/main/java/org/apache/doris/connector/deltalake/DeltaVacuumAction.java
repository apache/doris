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

import org.apache.doris.connector.deltalake.DeltaLakeProcedureOps.VacuumMode;
import org.apache.doris.connector.deltalake.DeltaLakeProcedureOps.VacuumRequest;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.util.concurrent.Uninterruptibles;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Native Delta Lake {@code VACUUM} executor supporting {@code FULL} and {@code LITE} modes,
 * {@code DRY RUN}, unconditional reader+writer {@code vacuumProtocolCheck}, 168-hour safety
 * threshold enforcement, and 6-source reference protection across Filesystem, Glue, and UC.
 */
final class DeltaVacuumAction {
    static final long MIN_SAFE_RETENTION_MILLIS = TimeUnit.HOURS.toMillis(168);
    static final String LAST_VACUUM_INFO_FILE = "_last_vacuum_info";
    private static final String LAST_VACUUM_VERSION_FIELD = "latestCommitVersionOutsideOfRetentionWindow";
    private static final int MAX_TRACKED_PATHS = 5_000_000;
    private static final int IO_WORKERS = 8;
    private static final Logger LOG = LogManager.getLogger(DeltaVacuumAction.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final List<ConnectorColumn> DRY_RUN_COLUMNS = List.of(
            column("path", StringType.STRING),
            column("size_bytes", LongType.LONG));

    private static final List<ConnectorColumn> EXECUTE_COLUMNS = List.of(
            column("path", StringType.STRING),
            column("deleted_files_count", LongType.LONG),
            column("deleted_bytes", LongType.LONG),
            column("deleted_dirs_count", LongType.LONG));

    private DeltaVacuumAction() {
    }

    private static ConnectorColumn column(String name, io.delta.kernel.types.DataType type) {
        return new ConnectorColumn(name, DeltaLakeTypeMapping.toConnectorType(type, true, true),
                "", true, null).withSourceNullable(false);
    }

    static ConnectorProcedureResult execute(DeltaLakeRuntime runtime, DeltaLakeCatalogProperties properties,
            DeltaLakeTableHandle table, VacuumRequest request) {
        try {
            String tablePath = runtime.resolver.writableTablePath(table);
            var storage = runtime.writeStorage(table.reference());
            Engine engine = storage.engine();
            DeltaLakeFileIO io = storage.io();
            Snapshot latest = table.loadLatest(runtime, engine);

            DeltaLakeProcedureOps.checkMaintenance("vacuum", properties, table.reference().managed,
                    DeltaKernelCompat.tableFeatures(latest).contains("catalogManaged"));
            // Unconditional reader + writer protocol check (PROTOCOL.md: vacuumProtocolCheck).
            DeltaKernelCompat.validateAppend(latest, properties.getCatalogType());

            long configuredRetentionMillis = DeltaKernelCompat.deletedFileRetentionMillis(latest.getTableProperties());
            long effectiveRetentionMillis = request.retainHours() != null
                    ? Math.round(request.retainHours() * 3_600_000.0)
                    : configuredRetentionMillis;
            if (request.retentionCheckEnabled() && effectiveRetentionMillis < MIN_SAFE_RETENTION_MILLIS) {
                throw new DorisConnectorException("Delta VACUUM retention period (" + effectiveRetentionMillis
                        + " ms) is below the 168-hour safety threshold. Set \"retention_check_enabled\" = \"false\""
                        + " only when no concurrent readers or writers depend on older snapshots");
            }

            long nowMillis = System.currentTimeMillis();
            long cutoffMillis = nowMillis - effectiveRetentionMillis;

            Path rawRoot = new Path(tablePath);
            FileSystem fs = io.fileSystem(rawRoot);
            Path qualifiedRoot = fs.makeQualified(rawRoot);
            RootFence fence = RootFence.of(fs, qualifiedRoot);

            List<io.delta.kernel.utils.FileStatus> extraStaged = listStagedLogFiles(fs, qualifiedRoot);
            var refs = DeltaKernelCompat.collectVacuumReferences(
                    runtime, table, engine, latest, tablePath, cutoffMillis, extraStaged);

            ProtectedPaths protectedPaths = buildProtectedPaths(fence, refs);

            Discovery discovery = request.mode() == VacuumMode.LITE
                    ? discoverLite(runtime, fs, fence, table, engine, latest, tablePath, refs, protectedPaths,
                            cutoffMillis)
                    : discoverFull(fs, fence, latest, protectedPaths, cutoffMillis);

            List<CandidateFile> sortedCandidates = new ArrayList<>(discovery.files());
            sortedCandidates.sort(Comparator.comparing(CandidateFile::displayPath));

            if (request.dryRun()) {
                if (sortedCandidates.isEmpty()) {
                    return ConnectorProcedureResult.emptyResultSet(DRY_RUN_COLUMNS);
                }
                List<List<String>> rows = new ArrayList<>(sortedCandidates.size());
                for (CandidateFile candidate : sortedCandidates) {
                    rows.add(List.of(candidate.displayPath(), Long.toString(candidate.sizeBytes())));
                }
                return new ConnectorProcedureResult(DRY_RUN_COLUMNS, rows);
            }

            DeletionTotals deleted;
            long deletedDirs;
            try (var guard = DeltaMaintenanceGuard.acquire(io, tablePath, "VACUUM", latest.getVersion())) {
                // Discovery runs outside the guard. A RESTORE may have committed since it began.
                if (table.loadLatest(runtime, engine).getVersion() != latest.getVersion()) {
                    throw new DorisConnectorException("Delta table changed during VACUUM planning for "
                            + tablePath + ". Retry the statement");
                }
                deleted = deleteCandidates(runtime, fs, sortedCandidates);
                deletedDirs = deleteEmptyDirectories(fs, discovery.candidateDirs(),
                        protectedPaths.protectedDirs(), discovery.nonEmptyDirs());
                // An expired remove/CDC action may still point to a recently copied file. LITE
                // must replay that interval until the physical file has aged out as well.
                OptionalLong watermark = refs.latestVersionOutsideRetention();
                if (discovery.deferred() && watermark.isPresent()) {
                    watermark = refs.earliestAvailableVersion();
                }
                persistLastVacuumInfo(fs, qualifiedRoot, watermark);
            }

            return new ConnectorProcedureResult(EXECUTE_COLUMNS, List.of(List.of(
                    qualifiedRoot.toString(),
                    Long.toString(deleted.files()),
                    Long.toString(deleted.bytes()),
                    Long.toString(deletedDirs))));
        } catch (DorisConnectorException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            throw new DorisConnectorException("Delta VACUUM failed for " + table.getPath() + ": " + e.getMessage(), e);
        }
    }

    private static List<io.delta.kernel.utils.FileStatus> listStagedLogFiles(FileSystem fs, Path qualifiedRoot)
            throws IOException {
        Path stagedDir = new Path(new Path(qualifiedRoot, "_delta_log"), "_staged_commits");
        FileStatus[] entries;
        try {
            entries = fs.listStatus(stagedDir);
        } catch (FileNotFoundException missing) {
            return List.of();
        }
        List<io.delta.kernel.utils.FileStatus> result = new ArrayList<>();
        for (FileStatus entry : entries) {
            if (entry.isFile() && entry.getPath().getName().endsWith(".json")) {
                result.add(io.delta.kernel.utils.FileStatus.of(
                        entry.getPath().toString(), entry.getLen(), entry.getModificationTime()));
            }
        }
        return result;
    }

    private static ProtectedPaths buildProtectedPaths(RootFence fence, DeltaKernelCompat.VacuumReferences refs) {
        Set<String> files = new HashSet<>();
        Set<String> dirs = new HashSet<>();
        Consumer<String> record = relKey -> {
            if (files.add(relKey)) {
                if (files.size() > MAX_TRACKED_PATHS) {
                    throw new DorisConnectorException("Delta VACUUM exceeded maximum tracked file limit ("
                            + MAX_TRACKED_PATHS + ")");
                }
                addAncestorDirs(relKey, dirs);
            }
        };
        fence.forEachInsideRoot(refs.actionPaths(), refs.diskVectorPaths(), record);
        return new ProtectedPaths(files, dirs);
    }

    private static void addAncestorDirs(String relKey, Set<String> dirs) {
        int slash = relKey.lastIndexOf('/');
        while (slash > 0) {
            String parent = relKey.substring(0, slash);
            if (!dirs.add(parent)) {
                break;
            }
            slash = parent.lastIndexOf('/');
        }
    }

    private static Discovery discoverFull(FileSystem fs, RootFence fence, Snapshot latest,
            ProtectedPaths protectedPaths, long cutoffMillis) throws IOException {
        boolean hideIcebergMetadata = DeltaKernelCompat.icebergUniformEnabled(latest);
        Set<String> partitionPrefixes = DeltaKernelCompat.partitionDirPrefixes(latest);

        Map<String, CandidateFile> candidates = new LinkedHashMap<>();
        List<CandidateDir> candidateDirs = new ArrayList<>();
        Set<String> nonEmptyDirs = new HashSet<>();

        boolean deferred = false;
        Deque<DirFrame> queue = new ArrayDeque<>();
        queue.add(new DirFrame(fence.rootPath(), "", 0));

        while (!queue.isEmpty()) {
            if (Thread.currentThread().isInterrupted()) {
                throw new DorisConnectorException("Delta VACUUM directory listing interrupted");
            }
            DirFrame current = queue.poll();
            FileStatus[] entries;
            try {
                entries = fs.listStatus(current.path());
            } catch (FileNotFoundException missing) {
                continue;
            }
            for (FileStatus entry : entries) {
                String name = entry.getPath().getName();
                boolean topLevel = current.depth() == 0;
                if (isHiddenEntry(name, topLevel, partitionPrefixes, hideIcebergMetadata)) {
                    if (!current.relKey().isEmpty()) {
                        markDirAndAncestors(current.relKey(), nonEmptyDirs);
                    }
                    continue;
                }
                String relKey = fence.relativizeListedEntry(entry.getPath());
                if (entry.isDirectory()) {
                    int nextDepth = current.depth() + 1;
                    queue.add(new DirFrame(entry.getPath(), relKey, nextDepth));
                    candidateDirs.add(new CandidateDir(relKey, entry.getPath(), nextDepth));
                } else {
                    boolean protectedFile = protectedPaths.protectedFiles().contains(relKey);
                    if (!protectedFile && entry.getModificationTime() < cutoffMillis) {
                        if (candidates.size() >= MAX_TRACKED_PATHS) {
                            throw new DorisConnectorException("Delta VACUUM exceeded maximum candidate file limit ("
                                    + MAX_TRACKED_PATHS + ")");
                        }
                        candidates.putIfAbsent(relKey, new CandidateFile(
                                relKey, entry.getPath(), entry.getPath().toString(), entry.getLen()));
                    } else {
                        deferred |= !protectedFile;
                        addAncestorDirs(relKey, nonEmptyDirs);
                    }
                }
            }
        }
        return new Discovery(List.copyOf(candidates.values()), candidateDirs, nonEmptyDirs, deferred);
    }

    static boolean isHiddenEntry(String name, boolean topLevel, Set<String> partitionPrefixes,
            boolean hideIcebergMetadata) {
        if ("_delta_log".equals(name)) {
            return true;
        }
        if (topLevel && hideIcebergMetadata && "metadata".equals(name)) {
            return true;
        }
        if (name.startsWith(".") || name.startsWith("_")) {
            if (name.startsWith("_change_data") || name.startsWith("_delta_index")) {
                return false;
            }
            for (String prefix : partitionPrefixes) {
                if (name.startsWith(prefix)) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    private static Discovery discoverLite(DeltaLakeRuntime runtime, FileSystem fs, RootFence fence,
            DeltaLakeTableHandle table, Engine engine, Snapshot latest, String tablePath,
            DeltaKernelCompat.VacuumReferences refs, ProtectedPaths protectedPaths, long cutoffMillis)
            throws IOException {
        boolean hideIcebergMetadata = DeltaKernelCompat.icebergUniformEnabled(latest);
        OptionalLong lastVacuum = readLastVacuumInfo(fs, fence.rootPath());
        OptionalLong earliestOpt = refs.earliestAvailableVersion();
        if (earliestOpt.isEmpty()) {
            throw new DorisConnectorException("Delta VACUUM LITE requires retained commit logs; "
                    + "run VACUUM with \"mode\" = \"FULL\"");
        }
        long earliest = earliestOpt.getAsLong();
        long startVersion;
        if (lastVacuum.isPresent()) {
            startVersion = lastVacuum.getAsLong();
            if (earliest > startVersion) {
                throw new DorisConnectorException("Delta VACUUM LITE cannot run because commit logs between version "
                        + startVersion + " and " + earliest + " were already cleaned up; "
                        + "run VACUUM with \"mode\" = \"FULL\"");
            }
        } else {
            if (earliest > 0L) {
                throw new DorisConnectorException("Delta VACUUM LITE requires _last_vacuum_info or complete commit "
                        + "history from version 0 (earliest available: " + earliest + "); "
                        + "run VACUUM with \"mode\" = \"FULL\"");
            }
            startVersion = 0L;
        }

        OptionalLong endOpt = refs.latestVersionOutsideRetention();
        if (endOpt.isEmpty() || endOpt.getAsLong() < startVersion) {
            return new Discovery(List.of(), List.of(), Set.of(), false);
        }

        Set<String> rawActions = new HashSet<>();
        Set<String> rawVectors = new HashSet<>();
        DeltaKernelCompat.collectLiteVacuumCandidates(
                runtime, table, engine, tablePath, startVersion, endOpt.getAsLong(), rawActions, rawVectors);

        Map<String, Path> candidatePaths = new LinkedHashMap<>();
        fence.forEachInsideRoot(rawActions, rawVectors, relKey -> {
            if ("_delta_log".equals(relKey) || relKey.startsWith("_delta_log/")) {
                return;
            }
            if (hideIcebergMetadata && ("metadata".equals(relKey) || relKey.startsWith("metadata/"))) {
                return;
            }
            if (!protectedPaths.protectedFiles().contains(relKey)) {
                if (candidatePaths.size() >= MAX_TRACKED_PATHS) {
                    throw new DorisConnectorException("Delta VACUUM LITE exceeded maximum candidate file limit ("
                            + MAX_TRACKED_PATHS + ")");
                }
                candidatePaths.computeIfAbsent(relKey, key -> resolveRelativeSegments(fence.rootPath(), key));
            }
        });
        if (candidatePaths.isEmpty()) {
            return new Discovery(List.of(), List.of(), Set.of(), false);
        }

        List<Map.Entry<String, Path>> entries = List.copyOf(candidatePaths.entrySet());
        AtomicBoolean deferred = new AtomicBoolean();
        List<CandidateFile> verified = statLiteCandidates(runtime, fs, entries, cutoffMillis, deferred);

        Map<String, CandidateDir> parentDirs = new LinkedHashMap<>();
        for (CandidateFile file : verified) {
            collectAncestorCandidateDirs(fence.rootPath(), file.relKey(), parentDirs);
        }
        return new Discovery(verified, List.copyOf(parentDirs.values()), Set.of(), deferred.get());
    }

    private static List<CandidateFile> statLiteCandidates(DeltaLakeRuntime runtime, FileSystem fs,
            List<Map.Entry<String, Path>> entries, long cutoffMillis, AtomicBoolean deferred) throws IOException {
        int workers = Math.min(IO_WORKERS, entries.size());
        var pool = Executors.newFixedThreadPool(workers);
        AtomicInteger next = new AtomicInteger();
        var completion = new ExecutorCompletionService<List<CandidateFile>>(pool);
        try {
            for (int i = 0; i < workers; i++) {
                completion.submit(() -> runtime.execute(() -> {
                    List<CandidateFile> local = new ArrayList<>();
                    for (int idx = next.getAndIncrement(); idx < entries.size(); idx = next.getAndIncrement()) {
                        if (Thread.currentThread().isInterrupted()) {
                            throw new InterruptedException();
                        }
                        var item = entries.get(idx);
                        try {
                            FileStatus status = fs.getFileStatus(item.getValue());
                            if (!status.isFile()) {
                                continue;
                            }
                            if (status.getModificationTime() >= cutoffMillis) {
                                deferred.set(true);
                            } else {
                                Path qualified = status.getPath();
                                local.add(new CandidateFile(
                                        item.getKey(), qualified, qualified.toString(), status.getLen()));
                            }
                        } catch (FileNotFoundException ignored) {
                            // Already deleted by an earlier run.
                        }
                    }
                    return local;
                }));
            }
            List<CandidateFile> merged = new ArrayList<>();
            for (int i = 0; i < workers; i++) {
                merged.addAll(completion.take().get());
            }
            return merged;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DorisConnectorException("Delta VACUUM LITE file check interrupted", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof DorisConnectorException dce) {
                throw dce;
            }
            throw new IOException("Delta VACUUM LITE file check failed: " + e.getCause().getMessage(), e.getCause());
        } finally {
            pool.shutdownNow();
        }
    }

    private static void collectAncestorCandidateDirs(Path rootPath, String relKey, Map<String, CandidateDir> dirs) {
        int slash = relKey.lastIndexOf('/');
        while (slash > 0) {
            String dirRel = relKey.substring(0, slash);
            if (!dirRel.startsWith("_delta_log")) {
                int count = 1;
                for (int i = 0; i < dirRel.length(); i++) {
                    if (dirRel.charAt(i) == '/') {
                        count++;
                    }
                }
                int depth = count;
                dirs.computeIfAbsent(dirRel, key -> new CandidateDir(
                        key, resolveRelativeSegments(rootPath, key), depth));
            }
            slash = dirRel.lastIndexOf('/');
        }
    }

    private static Path resolveRelativeSegments(Path rootPath, String relativePath) {
        // The key is a filesystem name. Keep literal percent signs and colons in the first segment.
        return new Path(rootPath, new Path(null, null, relativePath));
    }

    private static void markDirAndAncestors(String relDir, Set<String> dirs) {
        if (dirs.add(relDir)) {
            addAncestorDirs(relDir, dirs);
        }
    }

    private static DeletionTotals deleteCandidates(DeltaLakeRuntime runtime, FileSystem fs,
            List<CandidateFile> candidates) throws IOException {
        if (candidates.isEmpty()) {
            return new DeletionTotals(0L, 0L);
        }
        int workers = Math.min(IO_WORKERS, candidates.size());
        var pool = Executors.newFixedThreadPool(workers);
        AtomicInteger next = new AtomicInteger();
        AtomicLong deletedCount = new AtomicLong();
        AtomicLong deletedBytes = new AtomicLong();
        var completion = new ExecutorCompletionService<Void>(pool);
        try {
            for (int i = 0; i < workers; i++) {
                completion.submit(() -> runtime.execute(() -> {
                    for (int idx = next.getAndIncrement(); idx < candidates.size(); idx = next.getAndIncrement()) {
                        if (Thread.currentThread().isInterrupted()) {
                            throw new InterruptedException();
                        }
                        CandidateFile candidate = candidates.get(idx);
                        try {
                            if (fs.delete(candidate.path(), false)) {
                                deletedCount.incrementAndGet();
                                deletedBytes.addAndGet(candidate.sizeBytes());
                            } else if (fs.exists(candidate.path())) {
                                throw new IOException("Filesystem refused non-recursive delete of " + candidate.path());
                            }
                        } catch (FileNotFoundException ignored) {
                            // Idempotent concurrent or retried cleanup.
                        }
                    }
                    return null;
                }));
            }
            for (int i = 0; i < workers; i++) {
                completion.take().get();
            }
            return new DeletionTotals(deletedCount.get(), deletedBytes.get());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DorisConnectorException("Delta VACUUM file deletion interrupted", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof DorisConnectorException dce) {
                throw dce;
            }
            throw new IOException("Delta VACUUM file deletion failed: " + e.getCause().getMessage(), e.getCause());
        } finally {
            // Stop assigning work on failure or cancellation. A delete already submitted to
            // storage must finish before RESTORE can revalidate files and publish its snapshot.
            next.set(candidates.size());
            pool.shutdown();
            Uninterruptibles.awaitTerminationUninterruptibly(pool);
        }
    }

    private static long deleteEmptyDirectories(FileSystem fs, List<CandidateDir> candidateDirs,
            Set<String> protectedDirs, Set<String> initialNonEmpty) {
        if (candidateDirs.isEmpty()) {
            return 0L;
        }
        Set<String> nonEmpty = new HashSet<>(initialNonEmpty);
        List<CandidateDir> sorted = new ArrayList<>(candidateDirs);
        sorted.sort(Comparator.comparingInt(CandidateDir::depth).reversed()
                .thenComparing(CandidateDir::relKey));
        long deleted = 0L;
        for (CandidateDir dir : sorted) {
            if (Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
                throw new DorisConnectorException("Delta VACUUM directory cleanup interrupted");
            }
            if (protectedDirs.contains(dir.relKey()) || nonEmpty.contains(dir.relKey())) {
                markDirAndAncestors(dir.relKey(), nonEmpty);
                continue;
            }
            try {
                FileStatus[] remaining = fs.listStatus(dir.path());
                if (remaining.length == 0 && fs.delete(dir.path(), false)) {
                    deleted++;
                } else if (remaining.length > 0) {
                    markDirAndAncestors(dir.relKey(), nonEmpty);
                }
            } catch (FileNotFoundException ignored) {
                // Virtual object-store prefix or already removed directory.
            } catch (IOException e) {
                markDirAndAncestors(dir.relKey(), nonEmpty);
                LOG.debug("Skipped empty directory cleanup for {} ({})", dir.path(), e.getMessage());
            }
        }
        return deleted;
    }

    static OptionalLong readLastVacuumInfo(FileSystem fs, Path qualifiedRoot) {
        Path infoPath = new Path(new Path(qualifiedRoot, "_delta_log"), LAST_VACUUM_INFO_FILE);
        try (InputStream in = fs.open(infoPath)) {
            JsonNode node = JSON.readTree(in);
            if (node == null || !node.isObject()) {
                throw new DorisConnectorException("Corrupted Delta _last_vacuum_info at " + infoPath
                        + "; run VACUUM with \"mode\" = \"FULL\"");
            }
            JsonNode field = node.get(LAST_VACUUM_VERSION_FIELD);
            if (field == null || field.isNull()) {
                return OptionalLong.empty();
            }
            if (!field.isIntegralNumber() || field.asLong() < 0L) {
                throw new DorisConnectorException("Invalid version in Delta _last_vacuum_info at " + infoPath
                        + "; run VACUUM with \"mode\" = \"FULL\"");
            }
            return OptionalLong.of(field.asLong());
        } catch (FileNotFoundException missing) {
            return OptionalLong.empty();
        } catch (DorisConnectorException e) {
            throw e;
        } catch (IOException e) {
            throw new DorisConnectorException("Cannot read Delta _last_vacuum_info at " + infoPath
                    + "; run VACUUM with \"mode\" = \"FULL\"", e);
        }
    }

    private static void persistLastVacuumInfo(FileSystem fs, Path qualifiedRoot, OptionalLong latestOutside) {
        OptionalLong effective = latestOutside;
        try {
            OptionalLong existing = readLastVacuumInfo(fs, qualifiedRoot);
            if (existing.isPresent()) {
                effective = effective.isPresent()
                        ? OptionalLong.of(Math.max(existing.getAsLong(), effective.getAsLong()))
                        : existing;
            }
        } catch (DorisConnectorException ignored) {
            // Overwrite corrupted _last_vacuum_info during FULL recovery.
        }
        Path infoPath = new Path(new Path(qualifiedRoot, "_delta_log"), LAST_VACUUM_INFO_FILE);
        ObjectNode node = JSON.createObjectNode();
        if (effective.isPresent()) {
            node.put(LAST_VACUUM_VERSION_FIELD, effective.getAsLong());
        } else {
            node.putNull(LAST_VACUUM_VERSION_FIELD);
        }
        try (OutputStream out = fs.create(infoPath, true)) {
            out.write((node.toString() + "\n").getBytes(StandardCharsets.UTF_8));
        } catch (IOException | RuntimeException e) {
            LOG.warn("Could not persist Delta _last_vacuum_info at {} ({})", infoPath, e.getMessage());
        }
    }

    private record ProtectedPaths(Set<String> protectedFiles, Set<String> protectedDirs) {
    }

    private record DirFrame(Path path, String relKey, int depth) {
    }

    private record CandidateFile(String relKey, Path path, String displayPath, long sizeBytes) {
    }

    private record CandidateDir(String relKey, Path path, int depth) {
    }

    private record Discovery(List<CandidateFile> files, List<CandidateDir> candidateDirs,
            Set<String> nonEmptyDirs, boolean deferred) {
    }

    private record DeletionTotals(long files, long bytes) {
    }

    /**
     * Canonicalizes URI paths and enforces strict table-root containment so {@code VACUUM} can
     * never escape {@code tableRoot} or miscompare percent-encoded vs raw partition paths.
     */
    static final class RootFence {
        private final FileSystem fs;
        private final Path rootPath;
        private final URI rootUri;
        private final String rootPrefix;

        private RootFence(FileSystem fs, Path rootPath, URI rootUri, String rootPrefix) {
            this.fs = fs;
            this.rootPath = rootPath;
            this.rootUri = rootUri;
            this.rootPrefix = rootPrefix;
        }

        static RootFence of(FileSystem fs, Path qualifiedRoot) {
            URI normalized = normalizeScheme(qualifiedRoot.toUri());
            String path = normalized.getPath();
            if (path == null || path.isEmpty()) {
                throw new DorisConnectorException("Invalid Delta table root path for VACUUM: " + qualifiedRoot);
            }
            String prefix = path.endsWith("/") ? path : path + "/";
            return new RootFence(fs, qualifiedRoot, normalized, prefix);
        }

        Path rootPath() {
            return rootPath;
        }

        String relativizeListedEntry(Path listedPath) {
            return relativize(listedPath).orElseThrow(() -> new DorisConnectorException(
                    "Refusing to VACUUM listed path outside Delta table root: " + listedPath));
        }

        Optional<String> relativize(Path candidate) {
            Path qualified = candidate.makeQualified(fs.getUri(), fs.getWorkingDirectory());
            URI uri = normalizeScheme(qualified.toUri());
            if (!Objects.equals(rootUri.getScheme(), uri.getScheme())
                    || !Objects.equals(rootUri.getAuthority(), uri.getAuthority())) {
                return Optional.empty();
            }
            // Compare physical names: an absolute log URI may escape '=' or Unicode that
            // listStatus returns literally. A Hive directory named "%2F" stays "%2F".
            String path = uri.getPath();
            if (path == null || !path.startsWith(rootPrefix)) {
                return Optional.empty();
            }
            String rel = path.substring(rootPrefix.length());
            while (rel.endsWith("/")) {
                rel = rel.substring(0, rel.length() - 1);
            }
            if (rel.isEmpty() || "..".equals(rel) || rel.startsWith("../")
                    || rel.endsWith("/..") || rel.contains("/../")) {
                return Optional.empty();
            }
            return Optional.of(rel);
        }

        void forEachInsideRoot(Set<String> actionPaths, Set<String> diskVectorPaths, Consumer<String> consumer) {
            for (String actionPath : actionPaths) {
                Path child;
                try {
                    URI uri = new URI(actionPath);
                    // An unescaped '?' or '#' in a legacy filename must not truncate the path.
                    child = uri.getRawQuery() == null && uri.getRawFragment() == null
                            ? new Path(uri) : new Path(actionPath);
                } catch (URISyntaxException e) {
                    // Legacy writers may have stored an unescaped name containing spaces.
                    child = new Path(actionPath);
                }
                relativize(new Path(rootPath, child)).ifPresent(consumer);
            }
            // Kernel's DeletionVectorDescriptor.getAbsolutePath already returns a filesystem name.
            for (String path : diskVectorPaths) {
                relativize(new Path(path)).ifPresent(consumer);
            }
        }

        private static URI normalizeScheme(URI uri) {
            String scheme = uri.getScheme();
            if ("s3a".equalsIgnoreCase(scheme)) {
                return URI.create("s3:" + uri.getRawSchemeSpecificPart()).normalize();
            }
            return uri.normalize();
        }
    }
}
