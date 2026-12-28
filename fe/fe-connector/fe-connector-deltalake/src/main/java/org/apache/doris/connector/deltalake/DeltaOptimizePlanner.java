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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;

import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Plans distributed Delta Lake {@code OPTIMIZE} compaction groups (bin-packing small and high-DV
 * files per partition) and formats {@code OPTIMIZE} execution / {@code DRY RUN} result sets.
 */
final class DeltaOptimizePlanner {
    static final String SCOPE_PLAN_KEY = "deltalake.optimize.plan";
    static final String SCOPE_PREVIEW_KEY = "deltalake.optimize.preview";
    static final double DEFAULT_MAX_DELETED_ROWS_RATIO = 0.05;
    private static final Set<String> OPTIMIZE_ARGUMENTS = Set.of(
            "target_file_size_bytes",
            "min_file_size_bytes",
            "max_deleted_rows_ratio",
            "dry_run",
            "zorder_by",
            "full",
            "min_cube_size_bytes");

    private static final List<ConnectorColumn> EXECUTE_COLUMNS = List.of(
            column("path", StringType.STRING),
            column("num_files_added", LongType.LONG),
            column("num_files_removed", LongType.LONG),
            column("bytes_added", LongType.LONG),
            column("bytes_removed", LongType.LONG),
            column("partitions_optimized", LongType.LONG),
            column("z_cubes_optimized", LongType.LONG),
            column("num_deletion_vectors_removed", LongType.LONG),
            column("num_deleted_rows_removed", LongType.LONG));

    private static final List<ConnectorColumn> DRY_RUN_COLUMNS = List.of(
            column("group_id", StringType.STRING),
            column("partition_values", StringType.STRING),
            column("strategy", StringType.STRING),
            column("candidate_files_count", LongType.LONG),
            column("candidate_bytes", LongType.LONG),
            column("candidate_dv_files_count", LongType.LONG));

    private DeltaOptimizePlanner() {
    }

    private static ConnectorColumn column(String name, io.delta.kernel.types.DataType type) {
        return new ConnectorColumn(name, DeltaLakeTypeMapping.toConnectorType(type, true, true),
                "", true, null).withSourceNullable(false);
    }

    record OptimizeRequest(
            Long targetFileSizeBytes,
            Long minFileSizeBytes,
            double maxDeletedRowsRatio,
            boolean dryRun,
            List<String> zorderColumns,
            boolean full,
            Long minCubeSizeBytes) {
    }

    record PlannedGroup(
            String groupId,
            String partitionDisplay,
            Map<String, String> physicalPartitionValues,
            String strategy,
            List<DeltaKernelCompat.OptimizeSourceFile> files,
            long totalBytes,
            int dvFileCount,
            long deletedRowsCount,
            long expectedSurvivingRows,
            String zcubeId,
            ConnectorRewriteGroup spiGroup) {
    }

    record OptimizePlan(
            String qualifiedPath,
            DeltaLakeTableHandle table,
            Snapshot pinnedSnapshot,
            long targetFileSizeBytes,
            String strategy,
            boolean rowTrackingEnabled,
            String predicateText,
            List<String> zorderColumns,
            List<String> clusteringColumns,
            List<PlannedGroup> groups,
            Map<String, DeltaKernelCompat.OptimizeSourceFile> sourceFilesByRawPath,
            Map<String, PlannedGroup> groupsById) {
    }

    record OptimizeMetrics(
            String path,
            long numFilesAdded,
            long numFilesRemoved,
            long bytesAdded,
            long bytesRemoved,
            long partitionsOptimized,
            long zcubesOptimized,
            long numDeletionVectorsRemoved,
            long numDeletedRowsRemoved) {
        ConnectorProcedureResult toResult() {
            return new ConnectorProcedureResult(EXECUTE_COLUMNS, List.of(List.of(
                    path,
                    Long.toString(numFilesAdded),
                    Long.toString(numFilesRemoved),
                    Long.toString(bytesAdded),
                    Long.toString(bytesRemoved),
                    Long.toString(partitionsOptimized),
                    Long.toString(zcubesOptimized),
                    Long.toString(numDeletionVectorsRemoved),
                    Long.toString(numDeletedRowsRemoved))));
        }

        static OptimizeMetrics zero(String path) {
            return new OptimizeMetrics(path, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L);
        }
    }

    static OptimizeRequest parseRequest(Map<String, String> arguments) {
        Map<String, String> values = DeltaLakeProcedureOps.normalizeArguments(
                "OPTIMIZE", arguments, OPTIMIZE_ARGUMENTS);
        Long targetSize = parsePositiveLong("target_file_size_bytes", values.get("target_file_size_bytes"));
        Long minSize = parseNonNegativeLong("min_file_size_bytes", values.get("min_file_size_bytes"));
        if (targetSize != null && minSize != null && minSize > targetSize) {
            throw new DorisConnectorException(
                    "Delta OPTIMIZE min_file_size_bytes (" + minSize + ") must not exceed target_file_size_bytes ("
                            + targetSize + ")");
        }
        double maxDvRatio = DEFAULT_MAX_DELETED_ROWS_RATIO;
        if (values.containsKey("max_deleted_rows_ratio")) {
            String raw = values.get("max_deleted_rows_ratio");
            if (raw == null || raw.isBlank()) {
                throw new DorisConnectorException("Delta OPTIMIZE max_deleted_rows_ratio must be in [0.0, 1.0]");
            }
            try {
                maxDvRatio = Double.parseDouble(raw.trim());
            } catch (NumberFormatException e) {
                throw new DorisConnectorException(
                        "Delta OPTIMIZE max_deleted_rows_ratio must be a number in [0.0, 1.0]: " + raw, e);
            }
            if (!Double.isFinite(maxDvRatio) || maxDvRatio < 0.0 || maxDvRatio > 1.0) {
                throw new DorisConnectorException(
                        "Delta OPTIMIZE max_deleted_rows_ratio must be within [0.0, 1.0]: " + raw);
            }
        }
        boolean dryRun = parseStrictBoolean("dry_run", values.get("dry_run"), false);
        boolean full = parseStrictBoolean("full", values.get("full"), false);
        Long minCubeSize = parsePositiveLong("min_cube_size_bytes", values.get("min_cube_size_bytes"));
        List<String> zorderCols = parseZOrderColumns(values.get("zorder_by"));
        return new OptimizeRequest(targetSize, minSize, maxDvRatio, dryRun, zorderCols, full, minCubeSize);
    }

    private static List<String> parseZOrderColumns(String raw) {
        if (raw == null) {
            return List.of();
        }
        if (raw.isBlank()) {
            throw new DorisConnectorException("Delta OPTIMIZE zorder_by must name at least one column");
        }
        List<String> cols = new ArrayList<>();
        Set<String> seen = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String part : raw.split(",", -1)) {
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                throw new DorisConnectorException("Delta OPTIMIZE zorder_by contains an empty column name: " + raw);
            }
            if (!seen.add(trimmed)) {
                throw new DorisConnectorException("Duplicate column in Delta OPTIMIZE zorder_by: " + trimmed);
            }
            cols.add(trimmed);
        }
        return List.copyOf(cols);
    }

    private static Long parsePositiveLong(String name, String raw) {
        if (raw == null) {
            return null;
        }
        try {
            long val = Long.parseLong(raw.trim());
            if (val > 0L) {
                return val;
            }
        } catch (NumberFormatException ignored) {
            // Handled below.
        }
        throw new DorisConnectorException("Delta OPTIMIZE " + name + " must be a positive integer: " + raw);
    }

    private static Long parseNonNegativeLong(String name, String raw) {
        if (raw == null) {
            return null;
        }
        try {
            long val = Long.parseLong(raw.trim());
            if (val >= 0L) {
                return val;
            }
        } catch (NumberFormatException ignored) {
            // Handled below.
        }
        throw new DorisConnectorException("Delta OPTIMIZE " + name + " must be a non-negative integer: " + raw);
    }

    private static boolean parseStrictBoolean(String name, String raw, boolean defaultValue) {
        if (raw == null) {
            return defaultValue;
        }
        String trimmed = raw.trim();
        if ("true".equalsIgnoreCase(trimmed)) {
            return true;
        }
        if ("false".equalsIgnoreCase(trimmed)) {
            return false;
        }
        throw new DorisConnectorException("Delta OPTIMIZE " + name + " must be 'true' or 'false': " + raw);
    }

    static List<ConnectorRewriteGroup> plan(ConnectorSession session, DeltaLakeRuntime runtime,
            DeltaLakeCatalogProperties properties, DeltaLakeTableHandle table,
            OptimizeRequest request, ConnectorPredicate whereCondition) {
        try {
            String tablePath = runtime.resolver.writableTablePath(table);
            var storage = runtime.writeStorage(table.reference());
            Engine engine = storage.engine();
            Snapshot pinned = table.loadLatest(runtime, engine);
            DeltaKernelCompat.prepareForConcurrentReads(pinned);

            DeltaLakeProcedureOps.checkMaintenance("optimize", properties, table.reference().managed,
                    DeltaKernelCompat.tableFeatures(pinned).contains("catalogManaged"));
            DeltaKernelCompat.validateAppend(pinned, properties.getCatalogType());
            DeltaKernelCompat.validateGlobalRowIdNames(pinned.getSchema());

            if (!request.zorderColumns().isEmpty()) {
                throw new DorisConnectorException("Delta OPTIMIZE zorder_by is not implemented yet");
            }
            if (request.full() || request.minCubeSizeBytes() != null) {
                throw new DorisConnectorException("Delta OPTIMIZE Liquid Clustering options are not implemented yet");
            }

            ZoneId zone = DeltaLakePartitionValues.sessionZone(session);
            DeltaLakeMetadataDelete partitionFilter = null;
            ConnectorExpression whereExpr = whereCondition == null ? null : whereCondition.getExpression();
            if (whereCondition != null) {
                if (whereExpr == null) {
                    throw new DorisConnectorException(
                            "Delta OPTIMIZE WHERE predicate contains an unconvertible expression");
                }
                if (pinned.getPartitionColumnNames().isEmpty()) {
                    throw new DorisConnectorException(
                            "Delta OPTIMIZE WHERE predicate is only supported on partitioned tables");
                }
                DeltaLakeMetadataDelete.verifyPartitionOnlyPredicate(pinned, whereExpr);
                partitionFilter = new DeltaLakeMetadataDelete(pinned, zone, whereExpr);
            }

            long targetFileSizeBytes = request.targetFileSizeBytes() != null
                    ? request.targetFileSizeBytes()
                    : DeltaLakeWritePlanProvider.targetFileSize(pinned);
            long minFileSizeBytes = request.minFileSizeBytes() != null
                    ? request.minFileSizeBytes()
                    : (long) Math.floor(0.75 * (double) targetFileSizeBytes);
            if (minFileSizeBytes > targetFileSizeBytes) {
                throw new DorisConnectorException(
                        "Delta OPTIMIZE min_file_size_bytes (" + minFileSizeBytes
                                + ") must not exceed target_file_size_bytes (" + targetFileSizeBytes + ")");
            }

            boolean rowTracking = DeltaKernelCompat.rowTrackingEnabled(pinned);
            List<DeltaKernelCompat.OptimizeSourceFile> activeFiles =
                    DeltaKernelCompat.collectActiveOptimizeFiles(engine, pinned, false, rowTracking);

            String qualifiedRoot = qualifyRoot(storage.io(), tablePath);
            List<PlannedGroup> plannedGroups = planBinPackGroups(
                    pinned, zone, activeFiles, partitionFilter, targetFileSizeBytes, minFileSizeBytes,
                    request.maxDeletedRowsRatio(), rowTracking);

            if (request.dryRun()) {
                ConnectorProcedureResult preview = renderDryRun(plannedGroups);
                stashResult(session, preview);
                return List.of();
            }

            if (plannedGroups.isEmpty()) {
                stashResult(session, OptimizeMetrics.zero(qualifiedRoot).toResult());
                return List.of();
            }

            Map<String, DeltaKernelCompat.OptimizeSourceFile> sourcesByPath = new LinkedHashMap<>();
            Map<String, PlannedGroup> groupsById = new LinkedHashMap<>();
            List<ConnectorRewriteGroup> spiGroups = new ArrayList<>(plannedGroups.size());
            for (PlannedGroup group : plannedGroups) {
                groupsById.put(group.groupId(), group);
                spiGroups.add(group.spiGroup());
                for (DeltaKernelCompat.OptimizeSourceFile file : group.files()) {
                    if (sourcesByPath.put(file.rawPath(), file) != null) {
                        throw new DorisConnectorException(
                                "Duplicate Delta OPTIMIZE source file across groups: " + file.rawPath());
                    }
                }
            }
            OptimizePlan plan = new OptimizePlan(
                    qualifiedRoot,
                    table,
                    pinned,
                    targetFileSizeBytes,
                    "BIN_PACK",
                    rowTracking,
                    whereExpr == null ? "[]" : "[\"" + whereExpr + "\"]",
                    List.of(),
                    List.of(),
                    List.copyOf(plannedGroups),
                    Map.copyOf(sourcesByPath),
                    Map.copyOf(groupsById));
            stashPlan(session, plan);
            return spiGroups;
        } catch (DorisConnectorException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            throw new DorisConnectorException("Delta OPTIMIZE planning failed for " + table.getPath()
                    + ": " + e.getMessage(), e);
        }
    }

    private static List<PlannedGroup> planBinPackGroups(
            Snapshot pinned,
            ZoneId zone,
            List<DeltaKernelCompat.OptimizeSourceFile> activeFiles,
            DeltaLakeMetadataDelete partitionFilter,
            long targetFileSizeBytes,
            long minFileSizeBytes,
            double maxDeletedRowsRatio,
            boolean rowTracking) throws IOException {
        Map<Map<String, String>, List<SelectedCandidate>> byPartition = new LinkedHashMap<>();
        long watermark = rowTracking ? DeltaLakeDeleteConflictChecker.highWatermark(pinned) : -1L;

        for (DeltaKernelCompat.OptimizeSourceFile file : activeFiles) {
            if (partitionFilter != null && !partitionFilter.matchesPartitionStrictly(file.physicalPartitionValues())) {
                continue;
            }
            boolean smallFile = file.sizeBytes() < minFileSizeBytes;
            boolean highDv = false;
            if (file.hasDv() && file.dvCardinality() > 0L) {
                long totalRows = file.numRecords().orElseThrow(() -> new DorisConnectorException(
                        "Missing physical row count for DV-bearing Delta file: " + file.rawPath()));
                if (file.dvCardinality() > totalRows) {
                    throw new DorisConnectorException("Invalid Delta DV cardinality exceeding physical row count: "
                            + file.rawPath());
                }
                double ratio = totalRows == 0L ? 1.0 : ((double) file.dvCardinality()) / ((double) totalRows);
                highDv = ratio > maxDeletedRowsRatio;
            }
            if (!smallFile && !highDv) {
                continue;
            }
            if (rowTracking) {
                long baseId = file.baseRowId().orElse(-1L);
                long defaultVer = file.defaultRowCommitVersion().orElse(-1L);
                long totalRows = file.numRecords().orElse(-1L);
                if (baseId < 0L || defaultVer < 0L || totalRows < 0L
                        || (totalRows > 0L && totalRows - 1L > watermark - baseId)) {
                    throw new DorisConnectorException(
                            "Invalid Delta row tracking metadata for OPTIMIZE source file: " + file.rawPath());
                }
            }
            byPartition.computeIfAbsent(file.physicalPartitionValues(), ignored -> new ArrayList<>())
                    .add(new SelectedCandidate(file, highDv));
        }

        List<PlannedGroup> result = new ArrayList<>();
        int groupSeq = 0;
        for (var partitionEntry : byPartition.entrySet()) {
            List<SelectedCandidate> candidates = partitionEntry.getValue();
            candidates.sort(Comparator.comparingLong((SelectedCandidate c) -> c.file().sizeBytes())
                    .thenComparing(c -> c.file().rawPath()));

            List<List<SelectedCandidate>> bins = new ArrayList<>();
            List<SelectedCandidate> currentBin = new ArrayList<>();
            long currentBytes = 0L;
            for (SelectedCandidate candidate : candidates) {
                long size = candidate.file().sizeBytes();
                if (!currentBin.isEmpty() && currentBytes > targetFileSizeBytes - size) {
                    bins.add(currentBin);
                    currentBin = new ArrayList<>();
                    currentBytes = 0L;
                }
                currentBin.add(candidate);
                currentBytes = Math.addExact(currentBytes, size);
            }
            if (!currentBin.isEmpty()) {
                bins.add(currentBin);
            }

            String partitionDisplay = formatPartitionDisplay(pinned, partitionEntry.getKey(), zone);
            for (List<SelectedCandidate> bin : bins) {
                // Keep multi-file compaction bins AND single-file bins selected to purge high-ratio DVs.
                if (bin.size() < 2 && !bin.get(0).selectedByDv()) {
                    continue;
                }
                String groupId = "group-" + (groupSeq++);
                Set<String> rawPaths = new LinkedHashSet<>(bin.size());
                List<DeltaKernelCompat.OptimizeSourceFile> groupFiles = new ArrayList<>(bin.size());
                long totalBytes = 0L;
                int dvFiles = 0;
                long deletedRows = 0L;
                long expectedSurviving = 0L;
                boolean allCountsKnown = true;
                for (SelectedCandidate item : bin) {
                    var f = item.file();
                    rawPaths.add(f.rawPath());
                    groupFiles.add(f);
                    totalBytes = Math.addExact(totalBytes, f.sizeBytes());
                    if (f.hasDv()) {
                        dvFiles++;
                        deletedRows = Math.addExact(deletedRows, f.dvCardinality());
                    }
                    if (f.numRecords().isPresent()) {
                        long live = f.numRecords().getAsLong() - f.dvCardinality();
                        if (live < 0L) {
                            throw new DorisConnectorException("Negative live row count in " + f.rawPath());
                        }
                        expectedSurviving = Math.addExact(expectedSurviving, live);
                    } else {
                        allCountsKnown = false;
                    }
                }
                ConnectorRewriteGroup spiGroup = new ConnectorRewriteGroup(
                        rawPaths,
                        groupFiles.size(),
                        totalBytes,
                        dvFiles,
                        groupId,
                        rowTracking);
                result.add(new PlannedGroup(
                        groupId,
                        partitionDisplay,
                        partitionEntry.getKey(),
                        "BIN_PACK",
                        List.copyOf(groupFiles),
                        totalBytes,
                        dvFiles,
                        deletedRows,
                        allCountsKnown ? expectedSurviving : -1L,
                        null,
                        spiGroup));
            }
        }
        return result;
    }

    private record SelectedCandidate(DeltaKernelCompat.OptimizeSourceFile file, boolean selectedByDv) {
    }

    private static String formatPartitionDisplay(Snapshot snapshot, Map<String, String> physicalPartitions,
            ZoneId zone) {
        if (snapshot.getPartitionColumnNames().isEmpty()) {
            return "{}";
        }
        Map<String, String> normalized = DeltaLakePartitionValues.normalize(snapshot, physicalPartitions, zone);
        return normalized.toString();
    }

    private static String qualifyRoot(DeltaLakeFileIO io, String tablePath) throws IOException {
        Path raw = new Path(tablePath);
        FileSystem fs = io.fileSystem(raw);
        return fs.makeQualified(raw).toString();
    }

    private static ConnectorProcedureResult renderDryRun(List<PlannedGroup> groups) {
        if (groups.isEmpty()) {
            return ConnectorProcedureResult.emptyResultSet(DRY_RUN_COLUMNS);
        }
        List<List<String>> rows = new ArrayList<>(groups.size());
        for (PlannedGroup group : groups) {
            rows.add(List.of(
                    group.groupId(),
                    group.partitionDisplay(),
                    group.strategy(),
                    Long.toString(group.files().size()),
                    Long.toString(group.totalBytes()),
                    Long.toString(group.dvFileCount())));
        }
        return new ConnectorProcedureResult(DRY_RUN_COLUMNS, rows);
    }

    private static void stashPlan(ConnectorSession session, OptimizePlan plan) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            throw new DorisConnectorException("Delta OPTIMIZE requires an active statement scope");
        }
        var slot = session.getStatementScope().computeIfAbsent(
                SCOPE_PLAN_KEY, () -> new java.util.concurrent.atomic.AtomicReference<OptimizePlan>());
        slot.set(plan);
    }

    static Optional<OptimizePlan> consumeStashedPlan(ConnectorSession session) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return Optional.empty();
        }
        var ref = session.getStatementScope().computeIfAbsent(
                SCOPE_PLAN_KEY, () -> new java.util.concurrent.atomic.AtomicReference<OptimizePlan>());
        return Optional.ofNullable(ref.getAndSet(null));
    }

    private static void stashResult(ConnectorSession session, ConnectorProcedureResult result) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return;
        }
        var slot = session.getStatementScope().computeIfAbsent(
                SCOPE_PREVIEW_KEY, () -> new java.util.concurrent.atomic.AtomicReference<ConnectorProcedureResult>());
        slot.set(result);
    }

    static Optional<ConnectorProcedureResult> consumeStashedResult(ConnectorSession session) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return Optional.empty();
        }
        var ref = session.getStatementScope().computeIfAbsent(
                SCOPE_PREVIEW_KEY, () -> new java.util.concurrent.atomic.AtomicReference<ConnectorProcedureResult>());
        return Optional.ofNullable(ref.getAndSet(null));
    }
}
