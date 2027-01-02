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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.RewriteCapableTransaction;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeCommitEntryType;

import com.google.common.collect.ImmutableList;
import io.delta.kernel.CommitRange;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.commit.CommitMetadata;
import io.delta.kernel.commit.CommitResponse;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/** One Delta write. Once publication is possible only storage evidence can release file ownership. */
final class DeltaLakeConnectorTransaction implements ConnectorTransaction, RewriteCapableTransaction {
    enum State {
        OPEN, COMMITTING, COMMITTED, DEFINITELY_ABORTED, STATE_UNKNOWN
    }

    private static final Logger LOG = LogManager.getLogger(DeltaLakeConnectorTransaction.class);
    private static final int MAX_APPEND_RETRIES = 10;
    private static final int MAX_OVERWRITE_RETRIES = 5;
    private static final int MAX_ROW_CHANGE_RETRIES = 5;
    private static final String HEX_HALF = "(?:0|[1-9a-f][0-9a-f]{0,15})";
    private static final Pattern QUERY_ID = Pattern.compile(HEX_HALF + "-" + HEX_HALF);
    private static final String FILE_SUFFIX = "-" + HEX_HALF + "-" + HEX_HALF
            + "-(?:0|[1-9][0-9]{0,19})\\.c000(?:\\.(?:snappy|zstd|gz|lz4))?\\.parquet";
    private static final Pattern GROUP_FILE = Pattern.compile("part-00000-(" + QUERY_ID + ")" + FILE_SUFFIX);
    private static final Pattern MAPPED_DIRECTORY = Pattern.compile("[0-9a-f]{2}");

    private final long transactionId;
    private final DeltaLakeRuntime runtime;
    private final Pattern fileName;
    private final Pattern cdcName;
    private final Map<String, TDeltaLakeCommitData> files = new LinkedHashMap<>();
    private final Map<String, TDeltaLakeCommitData> changeFiles = new LinkedHashMap<>();
    private Snapshot base;
    private DeltaLakeTableHandle table;
    private DeltaLakeUnityCatalog.WriteStorage storage;
    private String root;
    private Runnable invalidate;
    private DeltaLakeWriteSchema schema;
    private DeltaLakeOverwrite overwrite;
    private DeltaKernelCompat.RowChanges rowChanges;
    private DeltaLakeDeleteScan deleteScan;
    private DeltaLakeDeleteConflictChecker conflictChecker;
    private DeltaLakeRowChangeReports reports;
    private DeltaOptimizePlanner.OptimizePlan optimizePlan;
    private final Map<String, String> optimizeQueryToGroupId = new LinkedHashMap<>();
    private final Map<String, String> relativePathToGroupId = new LinkedHashMap<>();
    private final Map<String, String> filePathToRelative = new LinkedHashMap<>();
    private Set<String> registeredRewriteSources;
    private DeltaOptimizePlanner.OptimizeMetrics committedOptimizeMetrics;
    private int rewriteAddedDataFilesCount;
    private boolean invalidReport;
    private DeltaLakeStatementScope.ReadFence readFence = DeltaLakeStatementScope.ReadFence.NONE;
    private String probe;
    private State state = State.OPEN;
    private long rows;

    DeltaLakeConnectorTransaction(long transactionId, DeltaLakeRuntime runtime, String queryId) {
        this.transactionId = transactionId;
        this.runtime = runtime;
        if (queryId == null || !QUERY_ID.matcher(queryId).matches()) {
            throw new DorisConnectorException("A Delta write requires a valid Doris query ID");
        }
        String suffix = "-00000-" + Pattern.quote(queryId) + FILE_SUFFIX;
        fileName = Pattern.compile("part" + suffix);
        cdcName = Pattern.compile("cdc" + suffix);
    }

    synchronized void beginWrite(Snapshot snapshot, DeltaLakeWriteSchema binding, String location,
            DeltaLakeOverwrite overwrite, Runnable invalidateCaches) {
        beginWrite(snapshot, binding, location, overwrite, null,
                new DeltaLakeUnityCatalog.WriteStorage(runtime.engine, runtime.fileIO(), Map.of()), invalidateCaches);
    }

    synchronized void beginWrite(Snapshot snapshot, DeltaLakeWriteSchema binding, String location,
            DeltaLakeOverwrite overwrite, DeltaLakeTableHandle table, DeltaLakeUnityCatalog.WriteStorage storage,
            Runnable invalidateCaches) {
        beginWrite(snapshot, binding, location, overwrite, table, storage,
                DeltaLakeStatementScope.ReadFence.NONE, invalidateCaches);
    }

    synchronized void beginWrite(Snapshot snapshot, DeltaLakeWriteSchema binding, String location,
            DeltaLakeOverwrite overwrite, DeltaLakeTableHandle table, DeltaLakeUnityCatalog.WriteStorage storage,
            DeltaLakeStatementScope.ReadFence readFence, Runnable invalidateCaches) {
        if (state != State.OPEN || base != null) {
            throw new DorisConnectorException("Delta transaction is already bound or closed");
        }
        if (!new Path(location).equals(new Path(snapshot.getPath()))) {
            throw new DorisConnectorException("Delta INSERT output path differs from the analyzed table");
        }
        this.overwrite = overwrite;
        this.readFence = readFence;
        this.table = table;
        this.storage = storage;
        schema = binding;
        base = snapshot;
        root = location.endsWith("/") ? location : location + "/";
        invalidate = invalidateCaches;
    }

    synchronized void beginMetadataDelete(Snapshot snapshot, DeltaKernelCompat.RowChanges removals,
            DeltaLakeTableHandle table, DeltaLakeUnityCatalog.WriteStorage storage, DeltaLakeDeleteScan scan,
            DeltaLakeStatementScope.ReadFence readFence, Runnable invalidateCaches) {
        beginWrite(snapshot, null, snapshot.getPath(), null, table, storage, readFence, invalidateCaches);
        rowChanges = removals;
        deleteScan = scan;
        rows = removals.affectedRows();
    }

    synchronized void beginRowChange(Snapshot snapshot, DeltaLakeTableHandle table,
            DeltaLakeUnityCatalog.WriteStorage storage, DeltaLakeDeleteScan scan,
            DeltaLakeStatementScope.ReadFence readFence, DeltaLakeRowChangeReports reports, Runnable invalidateCaches) {
        beginWrite(snapshot, reports.writeSchema(), snapshot.getPath(), null, table, storage, readFence,
                invalidateCaches);
        this.reports = reports;
        deleteScan = scan;
    }

    synchronized void beginOptimize(DeltaOptimizePlanner.OptimizePlan plan,
            DeltaLakeUnityCatalog.WriteStorage storage, Runnable invalidateCaches) {
        beginWrite(plan.pinnedSnapshot(), DeltaLakeWriteSchema.from(plan.pinnedSnapshot()),
                plan.pinnedSnapshot().getPath(), null, plan.table(), storage,
                DeltaLakeStatementScope.ReadFence.NONE, invalidateCaches);
        this.optimizePlan = plan;
    }

    synchronized boolean isOptimize() {
        return optimizePlan != null;
    }

    synchronized Snapshot pinnedSnapshot() {
        if (base == null) {
            throw new DorisConnectorException("Delta transaction has no pinned snapshot");
        }
        return base;
    }

    synchronized Map<String, DeltaKernelCompat.OptimizeSourceFile> optimizeSources(Snapshot snapshot) {
        // Only the group handle bound to this exact plan may use the detached AddFiles.
        return optimizePlan != null && snapshot == optimizePlan.pinnedSnapshot()
                ? optimizePlan.sourceFilesByRawPath() : Map.of();
    }

    synchronized boolean optimizeRowTracking() {
        return optimizePlan != null && optimizePlan.rowTrackingEnabled();
    }

    synchronized long optimizeTargetFileSizeBytes() {
        if (optimizePlan == null) {
            throw new DorisConnectorException("Delta transaction is not an OPTIMIZE transaction");
        }
        return optimizePlan.targetFileSizeBytes();
    }

    synchronized void registerOptimizeGroupExecution(String groupId, String groupQueryId,
            DeltaLakeWriteSchema binding, DeltaLakeUnityCatalog.WriteStorage groupStorage) {
        if (state != State.OPEN || optimizePlan == null) {
            throw new DorisConnectorException("Delta OPTIMIZE transaction is not open for group registration");
        }
        if (groupQueryId == null || !QUERY_ID.matcher(groupQueryId).matches()) {
            throw new DorisConnectorException("Delta OPTIMIZE group requires a valid Doris query ID");
        }
        if (groupId != null && !optimizePlan.groupsById().containsKey(groupId)) {
            throw new DorisConnectorException("Unknown Delta OPTIMIZE group ID: " + groupId);
        }
        optimizeQueryToGroupId.put(groupQueryId, groupId);
        this.schema = binding;
        this.storage = groupStorage;
    }

    @Override
    public synchronized void registerRewriteSourceFiles(Set<String> dataFilePaths) {
        if (state != State.OPEN || optimizePlan == null) {
            throw new DorisConnectorException(
                    "registerRewriteSourceFiles called outside an open Delta OPTIMIZE transaction");
        }
        if (dataFilePaths == null || dataFilePaths.isEmpty()) {
            registeredRewriteSources = Set.of();
            return;
        }
        if (!optimizePlan.sourceFilesByRawPath().keySet().equals(dataFilePaths)) {
            throw new DorisConnectorException(
                    "Delta OPTIMIZE registered source files do not match planned source files");
        }
        registeredRewriteSources = Set.copyOf(dataFilePaths);
    }

    @Override
    public synchronized int getRewriteAddedDataFilesCount() {
        return rewriteAddedDataFilesCount;
    }

    synchronized Optional<DeltaOptimizePlanner.OptimizeMetrics> optimizeMetrics() {
        return Optional.ofNullable(committedOptimizeMetrics);
    }

    @Override
    public synchronized void addCommitData(byte[] fragment) {
        if (state != State.OPEN || base == null || rowChanges != null || invalidReport) {
            throw new DorisConnectorException(operationName() + " is not accepting commit data");
        }
        TDeltaLakeCommitData file = new TDeltaLakeCommitData();
        try {
            new TDeserializer(new TBinaryProtocol.Factory()).deserialize(file, fragment);
        } catch (TException e) {
            invalidReport = reports != null;
            throw new DorisConnectorException("Invalid Delta Lake file commit data", e);
        }
        if (reports != null) {
            try {
                if (file.getEntryType() == TDeltaLakeCommitEntryType.ADD_DATA_FILE
                        || file.getEntryType() == TDeltaLakeCommitEntryType.ADD_CDC_FILE) {
                    addDataFile(file);
                } else {
                    reports.add(file);
                }
                rows = reports.affectedRows();
            } catch (RuntimeException failure) {
                invalidReport = true;
                throw failure;
            }
            return;
        }
        if (file.isSetUpdatedRows() || file.isSetReferencedDataFilePath()
                || file.isSetEntryType() && file.getEntryType() != TDeltaLakeCommitEntryType.ADD_DATA_FILE) {
            throw new DorisConnectorException("Unexpected Delta row change report in an append");
        }
        addDataFile(file);
    }

    private void addDataFile(TDeltaLakeCommitData file) {
        String relative = ownedRelativePath(file);
        if (!file.isSetRowCount() || file.getRowCount() <= 0 || !file.isSetFileSize() || file.getFileSize() <= 0
                || !file.isSetModificationTime() || file.getModificationTime() < 0) {
            throw new DorisConnectorException("Invalid Delta Lake file size, row count or modification time: "
                    + file.getFilePath());
        }
        var outputs = file.getEntryType() == TDeltaLakeCommitEntryType.ADD_CDC_FILE ? changeFiles : files;
        TDeltaLakeCommitData previous = outputs.get(relative);
        if (previous != null) {
            if (!previous.equals(file)) {
                throw new DorisConnectorException("Inconsistent duplicate Delta file report: " + relative);
            }
            return;
        }
        if (reports != null) {
            reports.addData(file);
        } else {
            rows = Math.addExact(rows, file.getRowCount());
        }
        outputs.put(relative, file);
        filePathToRelative.put(file.getFilePath(), relative);
        if (reports == null && probe == null) {
            probe = DeltaKernelCompat.appendPath(relative);
        }
    }

    private String ownedRelativePath(TDeltaLakeCommitData file) {
        String path = file.getFilePath();
        if (path == null || !path.startsWith(root)) {
            throw new DorisConnectorException("Delta file is outside the INSERT table: " + path);
        }
        String relative = path.substring(root.length());
        boolean cdc = file.getEntryType() == TDeltaLakeCommitEntryType.ADD_CDC_FILE;
        if (cdc && !relative.startsWith("_change_data/")) {
            throw new DorisConnectorException("Delta CDC output is outside _change_data: " + path);
        }
        String[] parts = (cdc ? relative.substring("_change_data/".length()) : relative).split("/", -1);
        List<String> partitions = DeltaLakePartitionValues.fields(base).stream()
                .map(field -> field.getName()).toList();
        String leafName = parts[parts.length - 1];
        boolean nameMatches;
        String matchedOptimizeGroup = null;
        if (optimizePlan != null) {
            if (cdc) {
                throw new DorisConnectorException("Delta OPTIMIZE must not emit CDC files: " + path);
            }
            var match = GROUP_FILE.matcher(leafName);
            if (match.matches() && optimizeQueryToGroupId.containsKey(match.group(1))) {
                matchedOptimizeGroup = optimizeQueryToGroupId.get(match.group(1));
                nameMatches = true;
            } else {
                nameMatches = fileName.matcher(leafName).matches();
            }
        } else {
            nameMatches = (cdc ? cdcName : fileName).matcher(leafName).matches();
        }
        if (!file.isSetPartitionValues() || !file.isSetPartitionNullMask()
                || file.getPartitionValuesSize() != partitions.size()
                || file.getPartitionNullMaskSize() != partitions.size()
                || !nameMatches) {
            throw new DorisConnectorException("Invalid " + operationName() + " file name or partition arity: " + path);
        }
        if (matchedOptimizeGroup != null) {
            relativePathToGroupId.put(relative, matchedOptimizeGroup);
        }
        if (DeltaKernelCompat.hasColumnMapping(base)) {
            if (parts.length != 2 || !MAPPED_DIRECTORY.matcher(parts[0]).matches()) {
                throw new DorisConnectorException("Invalid Delta mapped file path: " + path);
            }
        } else {
            if (parts.length != partitions.size() + 1) {
                throw new DorisConnectorException("Invalid Delta partition path: " + path);
            }
            for (int i = 0; i < partitions.size(); i++) {
                String value = file.getPartitionNullMask().get(i) ? "" : file.getPartitionValues().get(i);
                if (!parts[i].equals(escapePartition(partitions.get(i)) + "=" + escapePartition(value))) {
                    throw new DorisConnectorException("Delta file path does not match its partition: " + path);
                }
            }
        }
        return relative;
    }

    // VHiveUtils::escape_path_name encodes these ASCII bytes in physical directory names.
    private static String escapePartition(String value) {
        if (value.isEmpty()) {
            return "__HIVE_DEFAULT_PARTITION__";
        }
        StringBuilder path = new StringBuilder();
        String hex = "0123456789ABCDEF";
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 32 || c == 127 || "\"#%'*/:=?\\{[]^".indexOf(c) >= 0) {
                path.append('%').append(hex.charAt(c >>> 4)).append(hex.charAt(c & 15));
            } else {
                path.append(c);
            }
        }
        return path.toString();
    }

    @Override
    public long getTransactionId() {
        return transactionId;
    }

    @Override
    public String profileLabel() {
        return "DELTALAKE";
    }

    @Override
    public synchronized long getUpdateCnt() {
        return rows;
    }

    @Override
    public void commit() {
        synchronized (this) {
            if (state == State.COMMITTED) {
                return;
            }
            if (state != State.OPEN) {
                throw new DorisConnectorException("Cannot commit Delta transaction in state " + state);
            }
            state = State.COMMITTING;
        }
        try {
            // An unbound/legacy transaction has NONE. A bound view also validates no-output writes.
            if (readFence != DeltaLakeStatementScope.ReadFence.NONE) {
                readFence.isSelfRead(base.getVersion());
            }
            // A static overwrite can remove existing files even when the SELECT produced no rows.
            boolean staticOverwrite = overwrite != null
                    && overwrite.mode() != DeltaLakeOverwrite.Mode.DYNAMIC_PARTITION;
            if (invalidReport) {
                throw new DorisConnectorException(operationName() + " received an invalid file report");
            }
            if (reports != null) {
                reports.validateComplete();
            }
            if (optimizePlan != null) {
                validateOptimizeComplete();
            }
            if (!files.isEmpty() || staticOverwrite || optimizePlan != null
                    || rowChanges != null && !rowChanges.isEmpty()
                    || reports != null && !reports.changes().isEmpty()) {
                runtime.execute(() -> {
                    publish();
                    return null;
                });
            }
            finish(State.COMMITTED);
        } catch (RuntimeException failure) {
            synchronized (this) {
                if (state == State.COMMITTED) {
                    LOG.warn("{} was committed before a post-commit failure", operationName(), failure);
                    return;
                }
                if (state == State.COMMITTING) {
                    finish(State.DEFINITELY_ABORTED); // failed before a publication attempt
                }
            }
            if (state == State.DEFINITELY_ABORTED) {
                deleteOwnedFiles();
            }
            throw failure;
        } finally {
            invalidateAndRelease();
        }
    }

    private void publish() throws IOException {
        Engine engine = storage.engine();
        Set<Path> checkedDirectories = new HashSet<>();
        if (reports != null) {
            for (var output : reports.vectors().entrySet()) {
                checkPhysicalLocation(output.getKey(), checkedDirectories);
                if (storage.io().getFileStatus(output.getKey()).getSize() != output.getValue().size) {
                    throw new DorisConnectorException("Delta deletion vector size mismatch: " + output.getKey());
                }
            }
            rowChanges = DeltaKernelCompat.rowChanges(engine, base, reports, files, changeFiles,
                    runtime.storageContext.getStorageContext()::normalizeStorageUri,
                    () -> Thread.currentThread().isInterrupted() || deleteScan != null && deleteScan.isCancelled());
        }
        for (TDeltaLakeCommitData file : com.google.common.collect.Iterables.concat(
                files.values(), changeFiles.values())) {
            checkPhysicalLocation(file.getFilePath(), checkedDirectories);
            if (reports != null
                    && storage.io().getFileStatus(file.getFilePath()).getSize() != file.getFileSize()) {
                throw new DorisConnectorException("Delta replacement size mismatch: " + file.getFilePath());
            }
        }
        if ((reports != null || optimizePlan != null)
                && Boolean.parseBoolean(base.getTableProperties().get(DeltaLakeIcebergCompat.V3))) {
            for (TDeltaLakeCommitData file : files.values()) {
                DeltaKernelCompat.verifyIcebergTracking(storage.io(), base, file,
                        optimizePlan != null || file.isSetReferencedDataFilePath());
            }
        }
        Predicate<Map<String, String>> target = overwrite == null ? null : overwrite.targets(base, files.values());
        DeltaLakeUnityCatalog catalog = managed() ? (DeltaLakeUnityCatalog) runtime.resolver : null;
        String fingerprint = DeltaKernelCompat.writeFingerprint(base);
        Set<URI> newFiles = new HashSet<>();
        if (overwrite != null) {
            files.values().forEach(file -> newFiles.add(new Path(file.getFilePath()).toUri()));
        }
        Snapshot attempt = base;
        for (int retries = 0; ; retries++) {
            checkRegistration();
            engine = storage.engine();
            DeltaKernelCompat.FileRemovals removals = rowChanges;
            DeltaKernelCompat.OptimizeFiles optimizeRemovals = null;
            if (optimizePlan != null) {
                optimizeRemovals = new DeltaKernelCompat.OptimizeFiles(
                        engine, attempt, optimizePlan, files, relativePathToGroupId);
                removals = optimizeRemovals;
            } else if (overwrite != null) {
                var replaced = new DeltaKernelCompat.OverwriteFiles(attempt,
                        overwrite.mode() == DeltaLakeOverwrite.Mode.WHOLE_TABLE, target);
                replaced.collect(engine, attempt, newFiles);
                removals = replaced;
            } else if (rowChanges != null) {
                rowChanges.checkCancelled();
            }
            DeltaLakeCommitReceipt receipt = new DeltaLakeCommitReceipt(table == null
                    ? DeltaKernelCompat.filesystemCommitSource(base.getPath())
                    : runtime.resolver.commitSource(table.getDatabase(), table.getTable(), table.reference()),
                    DeltaKernelCompat.commitProbe(probe, removals, files.keySet()));
            Attempts attempts = new Attempts(base.getCommitter(), receipt, DeltaKernelCompat.tableId(base));
            TransactionCommitResult result;
            try {
                var write = DeltaKernelCompat.prepareWrite(engine, attempt, attempts, files.values(), removals,
                        catalog, table);
                if (write.snapshot().getVersion() != attempt.getVersion() && (removals != null || catalog != null)) {
                    attempt = rebase(attempt, write.snapshot(), removals, fingerprint, retries);
                    continue;
                }
                if (removals != null && files.isEmpty() && removals.isEmpty()) {
                    return;
                }
                result = write.commit(engine, schema, files.values(), filePathToRelative, removals,
                        readFence.isSelfRead(base.getVersion()));
            } catch (Throwable problem) {
                // Receipt evidence wins even when a Kernel reporter replaces the stop signal with another failure.
                if (attempts.confirmedWinner >= 0) {
                    recoveredCommit(attempts.confirmedWinner, optimizeRemovals);
                    return;
                }
                if (attempts.unknown != null) {
                    finish(State.STATE_UNKNOWN);
                    var evidence = new RuntimeException("Cannot determine Delta commit ownership", attempts.unknown);
                    if (problem != attempts.unknown) {
                        evidence.addSuppressed(problem);
                    }
                    throw unknownOutcome(evidence);
                }
                if (problem instanceof Error error) {
                    throw error;
                }
                Exception failure = (Exception) problem;
                if ((removals != null || catalog != null) && attempts.uncertainVersions.isEmpty()
                        && !hasCause(failure, CommitStateUnknownException.class)
                        && failure instanceof MaxCommitRetryLimitReachedException limit
                        && DeltaKernelCompat.versionConflict(limit)) {
                    attempt = rebase(attempt, verifyTableIdentity(), removals, fingerprint, retries);
                    continue;
                }
                if (attempts.uncertainVersions.isEmpty() && !hasCause(failure, CommitStateUnknownException.class)
                        && failure instanceof MaxCommitRetryLimitReachedException limit
                        && DeltaKernelCompat.versionConflict(limit) && readFence.isSelfRead(base.getVersion())) {
                    throw selfReadConflict(failure);
                }
                recoveredCommit(resolveFailure(engine, attempts, failure), optimizeRemovals);
                return;
            }
            markCommitted(optimizeRemovals);
            boolean forceFullCrc = rowChanges != null
                    || (optimizeRemovals != null && optimizeRemovals.numDeletionVectorsRemoved() > 0L);
            if (publish(result.getVersion())) {
                DeltaKernelCompat.runCommitHooks(storage.engine(), base.getPath(), base.getProtocol(), result,
                        forceFullCrc);
            }
            return;
        }
    }

    private synchronized void markCommitted(DeltaKernelCompat.OptimizeFiles optimizeRemovals) {
        if (optimizeRemovals != null) {
            rewriteAddedDataFilesCount = files.size();
            committedOptimizeMetrics = optimizeRemovals.toMetrics(files.size());
        }
        state = State.COMMITTED;
    }

    private void validateOptimizeComplete() {
        if (registeredRewriteSources == null
                || !optimizePlan.sourceFilesByRawPath().keySet().equals(registeredRewriteSources)) {
            throw new DorisConnectorException(
                    "Delta OPTIMIZE did not register all planned source files before commit");
        }
        Map<String, Long> writtenRowsByGroup = new LinkedHashMap<>();
        long totalWrittenRows = 0L;
        for (var entry : files.entrySet()) {
            long count = entry.getValue().getRowCount();
            totalWrittenRows = Math.addExact(totalWrittenRows, count);
            String groupId = relativePathToGroupId.get(entry.getKey());
            if (groupId == null && optimizePlan.groups().size() == 1) {
                groupId = optimizePlan.groups().get(0).groupId();
            }
            if (groupId != null) {
                writtenRowsByGroup.merge(groupId, count, Math::addExact);
                schema.validateOptimizePartition(entry.getValue(),
                        optimizePlan.groupsById().get(groupId).physicalPartitionValues());
            }
        }
        boolean allGroupsKnown = true;
        long totalExpectedSurviving = 0L;
        for (DeltaOptimizePlanner.PlannedGroup group : optimizePlan.groups()) {
            if (group.expectedSurvivingRows() < 0L) {
                allGroupsKnown = false;
                continue;
            }
            totalExpectedSurviving = Math.addExact(totalExpectedSurviving, group.expectedSurvivingRows());
            if (relativePathToGroupId.size() == files.size()) {
                long groupWritten = writtenRowsByGroup.getOrDefault(group.groupId(), 0L);
                if (groupWritten != group.expectedSurvivingRows()) {
                    throw new DorisConnectorException("Delta OPTIMIZE row count conservation mismatch in "
                            + group.groupId() + ": expected " + group.expectedSurvivingRows()
                            + " surviving rows, wrote " + groupWritten);
                }
            }
        }
        if (allGroupsKnown && totalWrittenRows != totalExpectedSurviving) {
            throw new DorisConnectorException("Delta OPTIMIZE row count conservation mismatch: expected "
                    + totalExpectedSurviving + " surviving rows, wrote " + totalWrittenRows);
        }
    }

    private Snapshot rebase(Snapshot attempt, Snapshot latest, DeltaKernelCompat.FileRemovals removals,
            String fingerprint, int retries) throws IOException {
        if (rowChanges != null) {
            rowChanges.checkCancelled();
            // An unmatched source row is a read of absence. No set of existing file
            // paths proves that a concurrent insert could not have matched that row.
            if (rowChanges.operation == WriteOperation.MERGE) {
                throw new DorisConnectorException("Delta MERGE conflicts with target version "
                        + latest.getVersion() + ". Retry the statement");
            }
            if (retries >= MAX_ROW_CHANGE_RETRIES) {
                throw new DorisConnectorException(operationName() + " exhausted " + retries
                        + " retries at version " + latest.getVersion());
            }
            // The locator itself reads the target. Keep version validation, but handle
            // additional self-reads separately from an ordinary position scan.
            readFence.isSelfRead(base.getVersion());
            if (deleteScan == null || latest.getVersion() <= attempt.getVersion()
                    || !fingerprint.equals(DeltaKernelCompat.writeFingerprint(latest))) {
                throw new DorisConnectorException("Concurrent table change during " + operationName() + " at version "
                        + latest.getVersion() + ". Retry the statement");
            }
            if (conflictChecker == null) {
                conflictChecker = new DeltaLakeDeleteConflictChecker(rowChanges, deleteScan.readSet());
            }
            conflictChecker.check(storage.engine(), attempt, latest,
                    commitRange(attempt.getVersion() + 1, latest.getVersion()));
            return latest;
        }
        int maxRetries = (overwrite == null && optimizePlan == null) ? MAX_APPEND_RETRIES : MAX_OVERWRITE_RETRIES;
        if (retries == maxRetries) {
            throw new DorisConnectorException(operationName() + " exhausted " + retries + " retries");
        }
        if (latest.getVersion() > attempt.getVersion() && readFence.isSelfRead(base.getVersion())) {
            throw selfReadConflict(null);
        }
        if (latest.getVersion() <= attempt.getVersion()
                || !fingerprint.equals(DeltaKernelCompat.writeFingerprint(latest))) {
            throw new DorisConnectorException("Concurrent table change during " + operationName());
        }
        if (removals instanceof DeltaKernelCompat.OverwriteFiles replaced) {
            replaced.checkInterveningCommits(storage.engine(),
                    commitRange(attempt.getVersion() + 1, latest.getVersion()));
        } else if (removals instanceof DeltaKernelCompat.OptimizeFiles optimized) {
            optimized.checkInterveningCommits(storage.engine(),
                    commitRange(attempt.getVersion() + 1, latest.getVersion()));
        }
        return latest;
    }

    private DorisConnectorException selfReadConflict(Throwable cause) {
        return new DorisConnectorException("Delta " + operationName()
                + " self-read conflicts with a concurrent table version; retry the statement", cause);
    }

    private long resolveFailure(Engine engine, Attempts attempts, Exception failure) {
        boolean reportedUnknown = hasCause(failure, CommitStateUnknownException.class);
        if (attempts.uncertainVersions.isEmpty() && !reportedUnknown
                && (attempts.attemptedVersions.isEmpty() || failure instanceof ConcurrentWriteException
                        || failure instanceof MaxCommitRetryLimitReachedException)) {
            throw new DorisConnectorException(operationName() + " was aborted for " + base.getPath() + ": "
                    + failure.getMessage(), failure);
        }
        // From this point every exception, including an unreadable or compacted log, preserves the files.
        finish(State.STATE_UNKNOWN);
        Set<Attempt> versions = attempts.uncertainVersions;
        if (versions.isEmpty() && reportedUnknown) {
            // An explicit unknown outcome takes precedence over the committer's conflict flags.
            versions = attempts.attemptedVersions;
        }
        long winner = -1;
        boolean complete = !versions.isEmpty();
        for (Attempt attempt : ImmutableList.copyOf(versions).reverse()) {
            try {
                var receipt = attempt.verify(engine);
                if (receipt.verdict() == DeltaLakeCommitReceipt.Verdict.OWN) {
                    winner = attempt.version();
                    break;
                }
                if (receipt.verdict() == DeltaLakeCommitReceipt.Verdict.UNKNOWN) {
                    complete = false;
                    failure.addSuppressed(receipt.failure());
                }
            } catch (RuntimeException e) {
                if (complete) {
                    failure.addSuppressed(e);
                }
                complete = false;
            }
        }
        if (winner >= 0) {
            return winner;
        }
        if (complete) {
            // A positive probe already proves our write. Negative evidence must also belong
            // to the same table incarnation before it can authorize deletion.
            try {
                verifyTableIdentity();
            } catch (IOException | RuntimeException inaccessible) {
                failure.addSuppressed(inaccessible);
                throw unknownOutcome(failure);
            }
            finish(State.DEFINITELY_ABORTED);
            throw new DorisConnectorException("Other transactions occupied all attempted Delta versions", failure);
        }
        throw unknownOutcome(failure);
    }

    private void recoveredCommit(long winner, DeltaKernelCompat.OptimizeFiles optimizeRemovals) {
        markCommitted(optimizeRemovals);
        try {
            if (publish(winner)) {
                DeltaKernelCompat.recoveredCommitHooks(storage.engine(), base, winner);
            }
        } catch (Throwable failure) {
            LOG.warn("Failed post-commit work for recovered Delta version {}", winner, failure);
        }
    }

    private DorisConnectorException unknownOutcome(Exception failure) {
        String message = operationName() + " commit state is unknown for " + base.getPath()
                + ". Check $history before retrying. Data files have been retained.";
        SQLException unknown = new SQLException(message, "08007");
        unknown.addSuppressed(failure);
        return new DorisConnectorException(message, unknown);
    }

    private String operationName() {
        if (optimizePlan != null) {
            return "Delta OPTIMIZE";
        }
        if (reports != null) {
            return "Delta " + reports.operation();
        }
        if (rowChanges != null) {
            return "Delta DELETE";
        }
        return overwrite == null ? "Delta INSERT" : "Delta OVERWRITE";
    }

    private boolean managed() {
        return table != null && table.reference().managed;
    }

    private CommitRange commitRange(long start, long end) {
        return managed() ? table.commitRange(runtime, storage.engine(), start, end)
                : DeltaKernelCompat.filesystemCommitRange(storage.engine(), base.getPath(), start, end);
    }

    private boolean publish(long version) {
        if (!managed()) {
            return true;
        }
        try {
            // Identity verification can replace the engine with a fresh UC write grant.
            Snapshot latest = verifyTableIdentity();
            return DeltaKernelCompat.publishIfNeeded(storage.engine(), latest, version);
        } catch (IOException | RuntimeException e) {
            LOG.warn("Could not reload committed Unity Catalog version {} for publication ({})",
                    version, e.getClass().getSimpleName());
            return false;
        }
    }

    private void checkRegistration() throws IOException {
        if (table == null || runtime.properties.getCatalogType() == DeltaLakeCatalogType.FILESYSTEM) {
            return;
        }
        if (deleteScan != null && runtime.resolver instanceof DeltaLakeGlueCatalog glue) {
            deleteScan.checkRegistration(glue.registrationForDelete(table));
        } else {
            runtime.resolver.writableTablePath(table);
            if (deleteScan != null && runtime.resolver instanceof DeltaLakeUnityCatalog) {
                // A READ grant verifies visibility, not authorization to publish or reclaim
                // files after a long scan. Reacquire READ_WRITE for this exact registration.
                storage = runtime.writeStorage(table.reference());
            }
        }
    }

    private Snapshot verifyTableIdentity() throws IOException {
        checkRegistration();
        return loadSameTable(Optional.empty());
    }

    private Snapshot loadSameTable(Optional<Long> version) throws IOException {
        Snapshot snapshot;
        if (managed()) {
            snapshot = table.reference().load(storage.engine(), runtime.resolver,
                    table.getDatabase(), table.getTable(), version);
        } else {
            var builder = TableManager.loadSnapshot(base.getPath());
            snapshot = version.map(builder::atVersion).orElse(builder).build(storage.engine());
        }
        if (!DeltaKernelCompat.tableId(base).equals(DeltaKernelCompat.tableId(snapshot))) {
            throw new IOException("The Delta table was replaced during " + operationName() + ": " + base.getPath());
        }
        return snapshot;
    }

    private void checkPhysicalLocation(String path, Set<Path> checkedDirectories) throws IOException {
        Path target = new Path(path);
        String scheme = target.toUri().getScheme();
        if (!"file".equalsIgnoreCase(scheme) && !"hdfs".equalsIgnoreCase(scheme)) {
            return; // Object storage has keys, not symbolic links.
        }
        FileSystem fs = storage.io().fileSystem(target);
        Path boundary = new Path(root).getParent();
        for (Path dir = target.getParent(); !dir.equals(boundary); dir = dir.getParent()) {
            if (!checkedDirectories.contains(dir)) {
                if (!hasExpectedType(fs, dir, true)) {
                    throw new IOException("Invalid " + operationName() + " directory: " + dir);
                }
                checkedDirectories.add(dir);
            }
        }
        if (!hasExpectedType(fs, target, false)) {
            throw new IOException("Expected a regular " + operationName() + " file: " + target);
        }
    }

    private static boolean hasExpectedType(FileSystem fs, Path path, boolean directory) throws IOException {
        if ("file".equalsIgnoreCase(fs.getUri().getScheme())) {
            // Local Hadoop link-status can follow symlinks when native stat is unavailable.
            BasicFileAttributes attributes = Files.readAttributes(Paths.get(fs.makeQualified(path).toUri()),
                    BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            return directory ? attributes.isDirectory() : attributes.isRegularFile();
        }
        FileStatus status = fs.getFileLinkStatus(path);
        return !status.isSymlink() && (directory ? status.isDirectory() : status.isFile());
    }

    private static boolean hasCause(Throwable failure, Class<? extends Throwable> type) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return true;
            }
        }
        return false;
    }

    // Never verify an earlier uncertain attempt using the most recent transaction ID.
    private record Attempt(long version, String txnId, String tableId, DeltaLakeCommitReceipt receipt) {
        DeltaLakeCommitReceipt.Result verify(Engine engine) {
            return receipt.verify(engine, version, txnId, tableId);
        }
    }

    private static final class Attempts implements Committer {
        private final Committer delegate;
        private final DeltaLakeCommitReceipt receipt;
        private final String tableId;
        private long confirmedWinner = -1;
        private Exception unknown;
        private final Set<Attempt> attemptedVersions = new LinkedHashSet<>();
        private final Set<Attempt> uncertainVersions = new LinkedHashSet<>();

        Attempts(Committer delegate, DeltaLakeCommitReceipt receipt, String tableId) {
            this.delegate = delegate;
            this.receipt = receipt;
            this.tableId = tableId;
        }

        @Override
        public CommitResponse commit(Engine engine, CloseableIterator<Row> actions, CommitMetadata metadata)
                throws CommitFailedException {
            long version = metadata.getVersion();
            if (!tableId.equals(DeltaKernelCompat.effectiveTableId(metadata))) {
                throw new CommitFailedException(false, false, "Delta table was replaced before publication");
            }
            var attempt = new Attempt(version, DeltaKernelCompat.transactionId(metadata), tableId, receipt);
            attemptedVersions.add(attempt);
            boolean newlyUncertain = uncertainVersions.add(attempt);
            try {
                CommitResponse response = delegate.commit(engine, actions, metadata);
                confirmedWinner = version;
                return response;
            } catch (CommitFailedException e) {
                if (e.isConflict()) {
                    var result = attempt.verify(engine);
                    if (result.verdict() == DeltaLakeCommitReceipt.Verdict.OWN) {
                        confirmedWinner = version;
                        throw new DeltaLakeCommitReceipt.Stop(e, result);
                    }
                    if (result.verdict() == DeltaLakeCommitReceipt.Verdict.UNKNOWN) {
                        var stop = new DeltaLakeCommitReceipt.Stop(e, result);
                        unknown = stop;
                        throw stop;
                    }
                    if (newlyUncertain) {
                        uncertainVersions.remove(attempt);
                    }
                }
                throw e;
            }
        }
    }

    private synchronized void finish(State outcome) {
        state = outcome;
    }

    @Override
    public void rollback() {
        synchronized (this) {
            if (state != State.OPEN) {
                return;
            }
            state = State.DEFINITELY_ABORTED;
        }
        try {
            deleteOwnedFiles();
        } finally {
            invalidateAndRelease();
        }
    }

    private void deleteOwnedFiles() {
        if (files.isEmpty() && changeFiles.isEmpty() && (reports == null || reports.vectors().isEmpty())) {
            return;
        }
        // Glue CTAS uses the same INSERT transaction as ordinary DML. Preserve files on
        // non-local storage on either path, even when this transaction reported them.
        if (runtime.resolver instanceof DeltaLakeGlueCatalog
                && !"file".equalsIgnoreCase(new Path(root).toUri().getScheme())) {
            return;
        }
        try {
            runtime.execute(() -> {
                Snapshot latest = verifyTableIdentity();
                Set<URI> unreferenced = new HashSet<>();
                files.values().forEach(file -> unreferenced.add(new Path(file.getFilePath()).toUri()));
                changeFiles.values().forEach(file -> unreferenced.add(new Path(file.getFilePath()).toUri()));
                if (reports != null) {
                    reports.vectors().keySet().forEach(path -> unreferenced.add(new Path(path).toUri()));
                }
                // A replayed fragment can belong to a previous commit or to a retained historical version.
                DeltaKernelCompat.excludeReferencedFiles(storage.engine(), base, unreferenced);
                if (latest.getVersion() != base.getVersion() && !unreferenced.isEmpty()) {
                    DeltaKernelCompat.excludeReferencedFiles(storage.engine(), latest, unreferenced);
                }
                if (reports != null && !unreferenced.isEmpty()) {
                    excludeRetainedDeleteFiles(latest, unreferenced);
                }
                Set<Path> checkedDirectories = new HashSet<>();
                for (URI candidate : unreferenced) {
                    String path = new Path(candidate).toString();
                    try {
                        checkPhysicalLocation(path, checkedDirectories);
                        storage.io().delete(path);
                    } catch (FileNotFoundException | java.nio.file.NoSuchFileException missing) {
                        // No file remains to reclaim.
                    } catch (IOException | RuntimeException e) {
                        LOG.warn("Could not remove aborted {} file {}", operationName(), path, e);
                    }
                }
                return null;
            });
        } catch (RuntimeException e) {
            LOG.warn("Could not reclaim files from aborted {}", operationName(), e);
        }
    }

    private void excludeRetainedDeleteFiles(Snapshot latest, Set<URI> candidates) throws IOException {
        Engine engine = storage.engine();
        long end = latest.getVersion();
        long first = DeltaKernelCompat.earliestHistoryVersion(engine, latest)
                .orElseThrow(() -> new IOException("No retained Delta commits for " + base.getPath()));
        if (first > end) {
            throw new IOException("Missing Delta history through version " + end);
        }
        if (first > 0) {
            long anchor = DeltaKernelCompat.earliestRecreatableVersion(engine, latest);
            // A later checkpoint can hide a gap in the commits since we started writing.
            // Neither the anchor nor the pinned base may be separated from the first retained JSON.
            if (anchor > end || first - 1 > anchor || first - 1 > base.getVersion()) {
                throw new IOException("Incomplete Delta history from version " + first + " for " + base.getPath());
            }
            if (anchor != base.getVersion() && anchor != end) {
                DeltaKernelCompat.excludeReferencedFiles(engine, loadSameTable(Optional.of(anchor)), candidates);
            }
        }
        // CDC and shared DVs can be referenced only by commits older than the write base.
        if (!candidates.isEmpty()) {
            DeltaKernelCompat.excludeHistoricalFiles(engine, base.getPath(), commitRange(first, end),
                    first, end, candidates);
        }
    }

    private void invalidateAndRelease() {
        if (invalidate != null) {
            try {
                invalidate.run();
            } catch (RuntimeException e) {
                LOG.warn("Could not invalidate caches after {}", operationName(), e);
            }
        }
        files.clear();
        changeFiles.clear();
        base = null;
        table = null;
        storage = null;
        schema = null;
        overwrite = null;
        rowChanges = null;
        deleteScan = null;
        conflictChecker = null;
        reports = null;
        optimizePlan = null;
        optimizeQueryToGroupId.clear();
        relativePathToGroupId.clear();
        filePathToRelative.clear();
        registeredRewriteSources = null;
        readFence = DeltaLakeStatementScope.ReadFence.NONE;
        invalidate = null;
    }

    @Override
    public void close() {
        rollback();
    }
}
