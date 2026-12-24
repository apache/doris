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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.RewriteCapableTransaction;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.kerberos.HadoopAuthenticator;
import org.apache.doris.thrift.TFileContent;
import org.apache.doris.thrift.TIcebergCommitData;

import com.google.common.base.Preconditions;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.IsolationLevel;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.Transactions;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.rest.DorisRESTSessionCatalog;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.io.IOException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Iceberg connector transaction (ports the legacy
 * {@code org.apache.doris.datasource.iceberg.IcebergTransaction} write lifecycle to the connector SPI).
 *
 * <p>Holds a single SDK {@link Transaction} / {@link Table} for one SQL statement and the accumulated
 * commit fragments ({@link TIcebergCommitData}, fed back from BE via {@link #addCommitData}). The SDK
 * transaction is opened — through the {@link IcebergCatalogOps} seam wrapped in the auth context — by
 * {@link #beginWrite}; {@link #commit()} builds the SDK operation for the {@link WriteOperation} from the
 * accumulated fragments, stages it onto the transaction, then flushes with {@code commitTransaction()}.</p>
 *
 * <p><b>Op selection (P6.3-T04).</b> Unlike the legacy class (which split {@code finishInsert} from
 * {@code commit}), the unified {@link ConnectorTransaction} SPI exposes only {@link #commit()} — so the
 * manifest build happens there (mirroring maxcompute): INSERT &rarr; AppendFiles; a bare OVERWRITE in
 * {@code static} mode ({@code iceberg_partition_overwrite_mode}, the default) &rarr;
 * OverwriteFiles.overwriteByRowFilter(alwaysTrue) (clears the whole table, including data from older
 * partition specs); a bare OVERWRITE in {@code dynamic} mode &rarr; ReplacePartitions; OVERWRITE ...
 * PARTITION(col=val) &rarr; OverwriteFiles.overwriteByRowFilter; OVERWRITE empty/unpartitioned &rarr;
 * OverwriteFiles (clears the table); DELETE &rarr; RowDelta (deletes); UPDATE/MERGE &rarr; RowDelta
 * (rows + deletes). The {@code IcebergWriterHelper} equivalents (DataFile / DeleteFile / Metrics /
 * PartitionData) live in {@link IcebergWriterHelper}.</p>
 *
 * <p><b>Conflict detection (P6.3-T05).</b> The DELETE/MERGE {@link RowDelta} commit is guarded by the
 * optimistic conflict-detection validation suite (validateFromSnapshot from the begin-time
 * {@link #baseSnapshotId} / conflictDetectionFilter / serializable validateNoConflictingDataFiles /
 * validateDeletedFiles / validateNoConflictingDeleteFiles / validateDataFilesExist) and, on a V3 table, the
 * deletion-vector "rewrite previous delete files" {@code removeDeletes}. The conflict-detection filter is the
 * O5-2 write constraint ({@link #applyWriteConstraint}, a neutral {@link ConnectorPredicate} converted lazily
 * at commit) ANDed with a commit-time identity-partition filter derived from the commit fragments.</p>
 *
 * <p><b>Live since the iceberg SPI cutover.</b> An {@code iceberg} catalog is served by this connector
 * plugin, so plugin-driven iceberg writes route through this class ({@link #beginWrite} is wired by
 * {@code planWrite}). The txn-id is the engine-allocated Doris global id, so the generic
 * {@code PluginDrivenTransactionManager} registers it in both the per-manager map and
 * {@code GlobalExternalTransactionInfoMgr} — no per-connector registration code is needed, mirroring
 * maxcompute.</p>
 */
public class IcebergConnectorTransaction implements ConnectorTransaction, RewriteCapableTransaction {

    private static final Logger LOG = LogManager.getLogger(IcebergConnectorTransaction.class);
    private static final String LEGACY_DELETE_ISOLATION_LEVEL = "delete_isolation_level";
    // Scope of a bare INSERT OVERWRITE (no PARTITION clause). Key + values are byte-identical to the fe-core
    // SessionVariable constants (the connector cannot import fe-core); the value reaches the commit through
    // ConnectorSession.getProperty, which reads the session-variable registry by name.
    private static final String ICEBERG_PARTITION_OVERWRITE_MODE = "iceberg_partition_overwrite_mode";
    private static final String PARTITION_OVERWRITE_MODE_DYNAMIC = "dynamic";
    private static final String PARTITION_OVERWRITE_MODE_STATIC = "static";

    private final long transactionId;
    private final IcebergCatalogOps catalogOps;
    private final ConnectorContext context;
    private final IcebergCatalogResourceTracker resourceTracker;
    private final String catalogFlavor;
    private final List<TIcebergCommitData> commitDataList = new ArrayList<>();
    // The raw data locations the sinks of this write commit their files under, registered by planWrite for
    // every sink it builds (several for a rewrite_data_files whose groups each plan one). Guarded by this,
    // like commitDataList.
    private final Set<String> commitLocations = new HashSet<>();

    // The single SDK transaction / table, opened lazily by beginWrite (the write plan binds the target
    // table only when the sink is planned). volatile: addCommitData / commit may run on different threads.
    private volatile Transaction transaction;
    private volatile Table table;
    private volatile IcebergStatementScope.TrackedTableLease tableLease;

    // Begin-once guard. A normal single-statement write calls beginWrite exactly once. A distributed
    // rewrite_data_files runs N per-group INSERT-SELECTs that SHARE this one transaction, and each group's
    // plan-time sink planWrite calls beginWrite again — concurrently (the groups run on the transient task
    // pool). Without this guard the shared SDK transaction (loaded.newTransaction()) would be rebuilt and the
    // OCC anchor (startingSnapshotId) re-pinned on every call, racing across threads. The first call loads the
    // table + pins the snapshot; the rest reuse it. Mirrors Trino's "begin the table-execute once at the
    // coordinator, the distributed tasks only write" model. No effect on single-statement writes.
    private final Object beginLock = new Object();
    private volatile boolean writeStarted = false;
    private boolean beginInProgress;
    private boolean closed;

    // Op context captured at begin time, consumed by commit() (the volatile transaction write at the end of
    // beginWrite publishes these plain writes to the commit thread).
    private WriteOperation writeOperation = WriteOperation.INSERT;
    private IsolationLevel rowLevelIsolationLevel;
    private boolean staticPartitionOverwrite;
    // True when iceberg_partition_overwrite_mode = 'static': a bare INSERT OVERWRITE clears the whole table
    // (every partition spec) instead of replacing only the partitions the new data lands in. Captured at begin
    // time from the session variable, whose default is 'static'; an absent variable also means 'static'.
    private boolean wholeTableOverwrite;
    private Map<String, String> staticPartitionValues = Collections.emptyMap();
    private String branchName;
    private IcebergWriteSchemaContext writeSchemaContext;
    private final IcebergWriteSchemaContext rewriteSchemaContext;
    // The default is deliberately unsorted until sink planning proves that it executes a complete order.
    private volatile SortOrder fileSortOrder = SortOrder.unsorted();
    // Protected by beginLock: all groups of a shared rewrite transaction must use the same file order.
    private boolean fileSortOrderBound;
    // The snapshot pinned at begin time for DELETE/MERGE and OVERWRITE (null for INSERT). Consumed by the
    // commit validation suite (validateFromSnapshot).
    private Long baseSnapshotId;
    // Session zone for human-readable TIMESTAMP partition value parsing (DV-T04-f).
    private ZoneId zone = ZoneOffset.UTC;

    // ── REWRITE (rewrite_data_files; live since the iceberg SPI cutover) ──
    // The original data files to remove, fed by updateRewriteFiles (the rewrite execution half hands it the
    // planner's RewriteDataGroup.getDataFiles() — FileScanTask.file()). The new compacted files arrive on the
    // shared commitDataList channel (like INSERT) and are materialized into filesToAdd at commit time.
    private final List<DataFile> filesToDelete = new ArrayList<>();
    private final List<DataFile> filesToAdd = new ArrayList<>();
    // OCC anchor: the current snapshot captured at begin time, passed verbatim to
    // RewriteFiles.validateFromSnapshot (-1 when the table has no snapshot). REWRITE uses this, NOT
    // baseSnapshotId (which drives the RowDelta path). Ported from legacy IcebergTransaction.startingSnapshotId.
    private long startingSnapshotId = -1L;

    // O5-2: the engine-extracted target-only write constraint (neutral form), stashed by applyWriteConstraint
    // at plan time and converted to an iceberg Expression lazily at commit (the table schema is only known
    // after beginWrite has loaded the table). volatile: applyWriteConstraint and commit may run on different
    // threads.
    private volatile ConnectorPredicate writeConstraint;

    public IcebergConnectorTransaction(long transactionId, IcebergCatalogOps catalogOps,
            ConnectorContext context) {
        this(transactionId, catalogOps, context, null, null);
    }

    IcebergConnectorTransaction(long transactionId, IcebergCatalogOps catalogOps,
            ConnectorContext context, IcebergCatalogResourceTracker resourceTracker) {
        this(transactionId, catalogOps, context, resourceTracker, null);
    }

    IcebergConnectorTransaction(long transactionId, IcebergCatalogOps catalogOps,
            ConnectorContext context, IcebergCatalogResourceTracker resourceTracker, String catalogFlavor) {
        this(transactionId, catalogOps, context, resourceTracker, catalogFlavor, null);
    }

    IcebergConnectorTransaction(long transactionId, IcebergCatalogOps catalogOps,
            ConnectorContext context, IcebergCatalogResourceTracker resourceTracker, String catalogFlavor,
            IcebergWriteSchemaContext rewriteSchemaContext) {
        this.transactionId = transactionId;
        this.catalogOps = catalogOps;
        this.context = context;
        this.resourceTracker = resourceTracker;
        this.catalogFlavor = catalogFlavor;
        this.rewriteSchemaContext = rewriteSchemaContext;
    }

    /**
     * Opens the single SDK transaction for {@code db.tableName} and applies the op-specific begin guards,
     * loading the table through the {@link IcebergCatalogOps} seam wrapped in the FE-injected auth context
     * (Kerberos UGI), mirroring {@code IcebergConnectorMetadata.loadTable} and legacy
     * {@code IcebergTransaction.begin{Insert,Delete,Merge}}.
     *
     * <p>Guards: an INSERT/OVERWRITE that targets a branch validates it exists and is a branch (not a tag); a
     * DELETE/MERGE requires format-version &ge; 2 (position deletes) and captures {@link #baseSnapshotId}.
     * Both {@code loadTable} and {@code newTransaction()} run inside {@code executeAuthenticated}:
     * {@code BaseTable.newTransaction()} issues an unconditional {@code TableOperations.refresh()} (a remote
     * metastore call), so it must carry the same auth context as the load (UT-invisible offline; verified at
     * P6.6 docker on a Kerberized HMS).</p>
     */
    public void beginWrite(ConnectorSession session, String db, String tableName, IcebergWriteContext ctx) {
        synchronized (beginLock) {
            while (beginInProgress && !writeStarted && !closed) {
                try {
                    beginLock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new DorisConnectorException("Interrupted while beginning iceberg write", e);
                }
            }
            if (closed) {
                throw new DorisConnectorException("Iceberg transaction is already closed");
            }
            if (writeStarted) {
                // Already begun. A shared distributed-rewrite transaction is opened once by the first group's
                // planWrite; subsequent concurrent group writes reuse the same loaded table + pinned OCC
                // snapshot. Single-statement writes call beginWrite exactly once, so this is never reached
                // for them (byte-identical to the pre-guard path).
                return;
            }
            beginInProgress = true;
        }
        this.writeOperation = ctx.getWriteOperation();
        this.staticPartitionOverwrite = ctx.isStaticPartitionOverwrite();
        String overwriteMode = session.getProperty(ICEBERG_PARTITION_OVERWRITE_MODE, String.class);
        this.wholeTableOverwrite = PARTITION_OVERWRITE_MODE_STATIC.equalsIgnoreCase(
                overwriteMode == null ? PARTITION_OVERWRITE_MODE_STATIC : overwriteMode);
        this.staticPartitionValues = ctx.getStaticPartitionValues();
        this.writeSchemaContext = ctx.getWriteSchemaContext();
        this.zone = IcebergTimeUtils.resolveSessionZone(session);
        try {
            context.executeAuthenticated(() -> {
                // Reuse the write planner's mutable table, never the frozen read view: newTransaction
                // refreshes operations to establish a fresh OCC base without mutating bound read metadata.
                // The pinned write context is validated on this write-only table and again at the final CAS.
                IcebergStatementScope.TrackedTable tracked = resourceTracker == null ? null
                        : IcebergStatementScope.sharedTrackedWritableTable(session, db, tableName,
                                resourceTracker, () -> catalogOps.loadTable(db, tableName),
                                table -> IcebergConnector.cachedTableCleanup(table, catalogFlavor));
                Table loaded = tracked == null
                        ? IcebergStatementScope.sharedWritableTable(session, db, tableName,
                                () -> catalogOps.loadTable(db, tableName))
                        : tracked.table();
                IcebergStatementScope.TrackedTableLease retained = tracked == null
                        ? null : tracked.retainLease();
                this.table = loaded;
                try {
                    IcebergEncryptionRead.checkWrite(loaded);
                    IcebergEncryptionRead.checkRestWrite(loaded, catalogFlavor, context);
                    validateBoundWriteGeneration(ctx, loaded);
                    IcebergWriterHelper.validateWriteFormat(loaded);
                    IcebergSchemaUtils.validateNoUnknownForWrite(loaded.schema());
                    if (writeSchemaContext != null) {
                        writeSchemaContext.validateCurrentSchema(loaded, ctx.isOverwrite());
                    }
                    applyBeginGuards(ctx, tableName);
                    Transaction opened = openTransaction(loaded, ctx.isOverwrite());
                    IcebergEncryptionRead.checkWrite(opened.table());
                    IcebergEncryptionRead.checkRestWrite(opened.table(), catalogFlavor, context);
                    // BaseTable.newTransaction refreshes metadata. Fence that second load too, closing the
                    // drop/recreate race between the initial generation check and transaction construction.
                    validateBoundWriteGeneration(ctx, loaded);
                    IcebergSchemaUtils.validateNoUnknownForWrite(loaded.schema());
                    if (writeSchemaContext != null) {
                        writeSchemaContext.validateCurrentSchema(loaded, ctx.isOverwrite());
                    }
                    // Reject invalid isolation before a sink can dispatch BE file writes. Read the SDK
                    // transaction's refreshed metadata and keep that selection for this statement's commit.
                    IsolationLevel isolationLevel = null;
                    if (writeOperation == WriteOperation.DELETE || writeOperation == WriteOperation.UPDATE
                            || writeOperation == WriteOperation.MERGE) {
                        isolationLevel = resolveIsolationLevel(opened.table(), writeOperation);
                    }
                    synchronized (beginLock) {
                        if (closed) {
                            this.table = null;
                            throw new IllegalStateException(
                                    "Iceberg transaction closed while its write table was loading");
                        }
                        this.rowLevelIsolationLevel = isolationLevel;
                        this.tableLease = retained;
                        retained = null;
                        this.transaction = opened;
                        writeStarted = true;
                    }
                    return null;
                } finally {
                    if (retained != null) {
                        retained.close();
                    }
                    if (tracked != null && !tracked.isStatementOwned()) {
                        tracked.close();
                    }
                }
            });
        } catch (Exception e) {
            synchronized (beginLock) {
                if (!writeStarted) {
                    table = null;
                    transaction = null;
                }
            }
            throw new DorisConnectorException(
                    "Failed to begin write for iceberg table " + tableName + ": " + e.getMessage(), e);
        } finally {
            synchronized (beginLock) {
                beginInProgress = false;
                beginLock.notifyAll();
            }
        }
    }

    private static void validateBoundWriteGeneration(IcebergWriteContext ctx, Table loaded) {
        String boundIdentity = ctx.getBoundWriteMetadataIdentity();
        // Reject a same-name replacement before opening its SDK transaction; the replacement must never
        // become the conflict baseline for a plan whose rows and defaults were bound against the old UUID.
        if (boundIdentity != null
                && !boundIdentity.equals(IcebergWritePlanProvider.writeMetadataIdentity(loaded))) {
            throw new IllegalArgumentException(
                    "Iceberg write metadata changed after the write was bound; retry the statement");
        }
    }

    /**
     * Opens the SDK transaction for {@code loaded}. On a Kerberos catalog the table's {@link FileIO} is wrapped
     * in a plugin-side Kerberos {@code doAs} ({@link IcebergAuthenticatedFileIO}). Every native write also
     * validates plaintext metadata through SDK refreshes and the final CAS.
     *
     * <p><b>Why (worker-pool split-brain).</b> {@link #commit()} runs {@code transaction.commitTransaction()} under
     * the caller-thread {@code doAs} ({@code context.executeAuthenticated}), but iceberg fans the parallel manifest
     * WRITE ({@code SnapshotProducer.writeManifests}, every INSERT/UPDATE/DELETE/MERGE/REWRITE) onto its shared
     * {@code ThreadPools.getWorkerPool()}. Those worker threads run OUTSIDE the caller {@code doAs} and — because
     * Doris never sets a process-wide login user (per-instance {@code getUGIFromSubject} only) — hit secured HDFS
     * with no Kerberos credentials ({@code Client cannot authenticate via:[TOKEN, KERBEROS]}). Pinning the pool's
     * TCCL ({@code pinIcebergWorkerPoolToPluginClassLoader}) fixes the classloader half but not the UGI half.
     *
     * <p><b>How.</b> {@code SnapshotProducer} takes its manifest {@code OutputFile} from {@code ops.io()}. Building
     * the transaction from ops whose {@code io()} is the auth-wrapping FileIO makes every manifest write capture the
     * plugin Kerberos {@code FileSystem} at factory time, so the deferred stream I/O on the worker thread inherits
     * it. The wrap mirrors {@code BaseTable.newTransaction()} exactly (same name + {@code MetricsReporter}); only
     * {@code io()} differs. Non-Kerberos catalogs keep their original FileIO.
     */
    private Transaction openTransaction(Table loaded, boolean requireCurrentPartitionSpec) {
        return openTransaction(loaded, context, writeSchemaContext, requireCurrentPartitionSpec, null, null,
                writeOperation == WriteOperation.REWRITE);
    }

    /**
     * Transaction-opening seam shared by the row-level write path and the whole-file metadata delete: wraps the
     * table's {@link TableOperations#io()} in the plugin Kerberos {@code doAs} so manifest work fanned onto
     * Iceberg's shared worker pool still authenticates, and optionally installs the pinned write-schema validator.
     */
    static Transaction openTransaction(Table loaded, ConnectorContext context,
            IcebergWriteSchemaContext writeSchemaContext, boolean requireCurrentPartitionSpec,
            String boundWriteMetadataIdentity, Long requiredSnapshotId) {
        return openTransaction(loaded, context, writeSchemaContext, requireCurrentPartitionSpec,
                boundWriteMetadataIdentity, requiredSnapshotId, false);
    }

    static Transaction openTransaction(Table loaded, ConnectorContext context,
            IcebergWriteSchemaContext writeSchemaContext, boolean requireCurrentPartitionSpec,
            String boundWriteMetadataIdentity, Long requiredSnapshotId, boolean rewrite) {
        IcebergEncryptionRead.checkWrite(loaded);
        HadoopAuthenticator auth = context instanceof TcclPinningConnectorContext
                ? ((TcclPinningConnectorContext) context).getPluginAuthenticator()
                : null;
        if (!(loaded instanceof HasTableOperations)) {
            Preconditions.checkState(writeSchemaContext == null,
                    "Iceberg write table %s does not expose table operations", loaded.name());
            Transaction opened = loaded.newTransaction();
            IcebergEncryptionRead.checkWrite(opened.table());
            return opened;
        }
        TableOperations realOps = ((HasTableOperations) loaded).operations();
        TableOperations writeOps = realOps;
        if (auth != null) {
            FileIO authIo = new IcebergAuthenticatedFileIO(realOps.io(), auth);
            writeOps = new IcebergAuthenticatedTableOperations(realOps, authIo);
        }
        boolean restRewrite = rewrite && DorisRESTSessionCatalog.isRestTableOperations(realOps);
        if (restRewrite) {
            // Fail before the groups write any files if the REST commit cannot protect the selected spec.
            checkRestRewriteSpec(realOps.current(), writeOps.io(), writeSchemaContext.getPartitionSpec().specId());
        }
        // Ordinary writes also need the refresh/CAS fence: encryption may be enabled after sink planning.
        writeOps = new ValidatingTableOperations(
                writeOps, writeSchemaContext, requireCurrentPartitionSpec, loaded.name(),
                boundWriteMetadataIdentity, requiredSnapshotId, realOps.current().formatVersion(),
                rewrite, restRewrite);
        return loaded instanceof BaseTable
                ? Transactions.newTransaction(loaded.name(), writeOps, ((BaseTable) loaded).reporter())
                : Transactions.newTransaction(loaded.name(), writeOps);
    }

    // REST checks the main snapshot ref atomically. Its immutable manifest list keeps these spec IDs
    // reachable during cleanExpiredMetadata even when the server merges a concurrent metadata-only commit.
    // Even the default ID can be reused after concurrent default changes and expiration. An ID comparison
    // alone cannot prove that the server will retain this exact definition when publishing the new snapshot.
    static void checkRestRewriteSpec(TableMetadata base, FileIO io, int specId) {
        if (base.currentSnapshot() == null
                || base.currentSnapshot().allManifests(io).stream().noneMatch(m -> m.partitionSpecId() == specId)) {
            throw new DorisConnectorException("Cannot rewrite to Iceberg REST partition spec " + specId
                    + ": no manifest in the current main snapshot protects it from expiration");
        }
    }

    private void validatePinnedWriterMetadata() {
        if (writeSchemaContext == null) {
            return;
        }
        table.refresh();
        writeSchemaContext.validateCurrentSchema(table, writeOperation == WriteOperation.OVERWRITE);
    }

    /**
     * Revalidates pinned writer metadata at the final Iceberg metadata CAS, including each retry after a
     * concurrent commit causes the SDK transaction to refresh and replay its pending updates.
     */
    private static final class ValidatingTableOperations implements TableOperations {
        private final TableOperations delegate;
        // Distributed rewrite has no schema context; its admitted format must still survive every retry.
        private final int admittedFormat;
        private final IcebergWriteSchemaContext writeSchemaContext;
        private final boolean requireCurrentPartitionSpec;
        private final boolean rewrite;
        private final boolean restRewrite;
        private final String tableName;
        // Non-null for a whole-file metadata delete: fences the final CAS (including retry replays) against a
        // same-name table replacement or a schema/partition rebind that happened after planning.
        private final String boundWriteMetadataIdentity;
        // Non-null for a whole-file metadata delete: requires the commit to apply to the exact snapshot the
        // affected-row preflight inspected, so a concurrent commit aborts instead of changing the removed set.
        private final Long requiredSnapshotId;

        private ValidatingTableOperations(TableOperations delegate,
                IcebergWriteSchemaContext writeSchemaContext,
                boolean requireCurrentPartitionSpec, String tableName,
                String boundWriteMetadataIdentity, Long requiredSnapshotId, int admittedFormat,
                boolean rewrite, boolean restRewrite) {
            this.rewrite = rewrite;
            this.restRewrite = restRewrite;
            this.delegate = delegate;
            this.writeSchemaContext = writeSchemaContext;
            this.requireCurrentPartitionSpec = requireCurrentPartitionSpec;
            this.tableName = tableName;
            this.boundWriteMetadataIdentity = boundWriteMetadataIdentity;
            this.requiredSnapshotId = requiredSnapshotId;
            IcebergWriterHelper.validateWriteFormat(admittedFormat);
            this.admittedFormat = admittedFormat;
        }

        @Override
        public TableMetadata current() {
            TableMetadata current = delegate.current();
            IcebergEncryptionRead.checkWrite(current);
            checkFormat(current);
            return current;
        }

        @Override
        public TableMetadata refresh() {
            TableMetadata refreshed = delegate.refresh();
            IcebergEncryptionRead.checkWrite(refreshed);
            checkFormat(refreshed);
            checkRequiredSnapshot(refreshed);
            return refreshed;
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            try {
                validateCommit(base, metadata);
            } catch (DorisConnectorException rejection) {
                if (rewrite) {
                    throw new RewriteValidationFailure(rejection);
                }
                throw rejection;
            }
            IcebergRestSchemaCompatibility.commitWithFormatFence(delegate, base, metadata, admittedFormat);
        }

        private void validateCommit(TableMetadata base, TableMetadata metadata) {
            IcebergEncryptionRead.checkWrite(base);
            IcebergEncryptionRead.checkWrite(metadata);
            checkFormat(base);
            checkFormat(metadata);
            if (writeSchemaContext != null || boundWriteMetadataIdentity != null || requiredSnapshotId != null) {
                // Context-free rewrites reuse the SDK's refresh/CAS retry; these extra fences need current metadata.
                TableMetadata refreshedMetadata = Preconditions.checkNotNull(
                        delegate.refresh(), "Iceberg table %s no longer exists", tableName);
                IcebergEncryptionRead.checkWrite(refreshedMetadata);
                checkFormat(refreshedMetadata);
                // REST returns authoritative metadata; the service may not expose its metadata JSON to clients.
                // Hadoop V1 can reuse a filename after DROP/CREATE and needs the physical read for identity.
                TableMetadata currentMetadata = restRewrite ? refreshedMetadata : TableMetadataParser.read(
                        delegate.io(),
                        Preconditions.checkNotNull(refreshedMetadata.metadataFileLocation(),
                                "Iceberg table %s has no current metadata file", tableName));
                IcebergEncryptionRead.checkWrite(currentMetadata);
                checkFormat(currentMetadata);
                Table currentTable = new BaseTable(
                        new StaticTableOperations(
                                currentMetadata, delegate.io(), delegate.locationProvider()),
                        tableName);
                if (writeSchemaContext != null) {
                    writeSchemaContext.validateCurrentSchema(
                            currentTable, requireCurrentPartitionSpec);
                }
                if (boundWriteMetadataIdentity != null
                        && !boundWriteMetadataIdentity.equals(
                                IcebergWritePlanProvider.writeMetadataIdentity(currentTable))) {
                    throw new DorisConnectorException(
                            "Iceberg write metadata changed after the write was bound; retry the statement");
                }
                checkRequiredSnapshot(currentMetadata);
            }
            if (restRewrite) {
                // The main ref in this attempt's REST POST must protect the same definition, including on retries.
                checkRestRewriteSpec(base, delegate.io(), writeSchemaContext.getPartitionSpec().specId());
            }
        }

        private void checkFormat(TableMetadata metadata) {
            if (metadata.formatVersion() != admittedFormat) {
                // A definite precommit refusal must be CleanableFailure so the SDK deletes staged metadata.
                throw new ValidationException("Iceberg table format changed during write for %s: admitted %s, found %s",
                        tableName, admittedFormat, metadata.formatVersion());
            }
        }

        /** Aborts a retry replay that would apply the delete to a snapshot other than the preflighted one. */
        private void checkRequiredSnapshot(TableMetadata metadata) {
            if (requiredSnapshotId == null) {
                return;
            }
            Snapshot current = metadata.currentSnapshot();
            if (current == null || current.snapshotId() != requiredSnapshotId) {
                throw new ValidationException(
                        "Table %s changed since the metadata delete preflight; retry the statement", tableName);
            }
        }

        @Override
        public FileIO io() {
            return delegate.io();
        }

        @Override
        public EncryptionManager encryption() {
            return delegate.encryption();
        }

        @Override
        public String metadataFileLocation(String fileName) {
            return delegate.metadataFileLocation(fileName);
        }

        @Override
        public LocationProvider locationProvider() {
            return delegate.locationProvider();
        }

        @Override
        public TableOperations temp(TableMetadata metadata) {
            checkFormat(metadata);
            // Interim snapshots skip final schema/snapshot fences, but must retain the transaction's format.
            return new ValidatingTableOperations(delegate.temp(metadata), null, false, tableName,
                    null, null, admittedFormat, false, false);
        }

        @Override
        public long newSnapshotId() {
            return delegate.newSnapshotId();
        }

        @Override
        public boolean requireStrictCleanup() {
            return delegate.requireStrictCleanup();
        }
    }

    /** Only raised by our final metadata checks, before this attempt reaches the catalog commit. */
    private static final class RewriteValidationFailure extends DorisConnectorException implements CleanableFailure {
        private RewriteValidationFailure(DorisConnectorException rejection) {
            super(rejection.getMessage(), rejection);
        }
    }

    private void applyBeginGuards(IcebergWriteContext ctx, String tableName) {
        WriteOperation op = ctx.getWriteOperation();
        if (op == WriteOperation.REWRITE) {
            // rewrite_data_files works directly on the main table (legacy IcebergTransaction.beginRewrite:175):
            // never targets a branch, never pins baseSnapshotId; instead it captures the current snapshot as the
            // OCC anchor for the commit-time RewriteFiles.validateFromSnapshot (-1 when the table has none).
            this.branchName = null;
            this.baseSnapshotId = null;
            Long current = getSnapshotIdIfPresent(table);
            this.startingSnapshotId = current != null ? current : -1L;
            return;
        }
        if (op == WriteOperation.DELETE || op == WriteOperation.UPDATE || op == WriteOperation.MERGE) {
            // RowDelta path: the merge/delete write never targets a branch (legacy beginMerge forces null).
            this.branchName = null;
            // [SHOULD-2] / Fix B: anchor baseSnapshotId at the statement's READ snapshot (the MVCC pin the
            // scan used, S_read), threaded onto the write handle and carried on the ctx. The commit-time
            // removeDeletes (option D) re-derives from baseSnapshotId, and BE unions the scan-time (S_read)
            // old deletes into the new DV — anchoring both at S_read keeps supply and remove on one snapshot
            // (no resurrection under a concurrent commit in the read->begin-write window). An explicitly pinned
            // -1 is the empty-table generation and must remain an OCC fence; only an unpinned caller may fall
            // back to the begin-time current snapshot.
            long pinnedReadSnapshot = ctx.getReadSnapshotId();
            // Keep both ternary arms boxed (Long): getSnapshotIdIfPresent returns null for an empty table
            // (no snapshot), and a primitive arm would force-unbox that null into an NPE.
            this.baseSnapshotId = ctx.isReadSnapshotResolved()
                    ? Long.valueOf(pinnedReadSnapshot) : getSnapshotIdIfPresent(table);
            if (table instanceof HasTableOperations) {
                int formatVersion = ((HasTableOperations) table).operations().current().formatVersion();
                if (formatVersion < 2) {
                    throw new IllegalArgumentException("Iceberg table " + tableName
                            + " must have format version 2 or higher for position deletes");
                }
            }
        } else {
            // INSERT / OVERWRITE (append path).
            if (ctx.getBranchName().isPresent()) {
                this.branchName = ctx.getBranchName().get();
                SnapshotRef branchRef = table.refs().get(branchName);
                if (branchRef == null) {
                    throw new IllegalArgumentException(branchName + " is not founded in " + tableName);
                } else if (!branchRef.isBranch()) {
                    throw new IllegalArgumentException(branchName
                            + " is a tag, not a branch. Tags cannot be targets for producing snapshots");
                }
                this.baseSnapshotId = op == WriteOperation.OVERWRITE
                        ? resolveOverwriteBaseSnapshot(ctx, branchRef.snapshotId(), tableName) : null;
            } else {
                this.branchName = null;
                this.baseSnapshotId = op == WriteOperation.OVERWRITE
                        ? resolveOverwriteBaseSnapshot(ctx, getSnapshotIdIfPresent(table), tableName) : null;
            }
        }
    }

    private Long resolveOverwriteBaseSnapshot(IcebergWriteContext ctx, Long targetHead, String tableName) {
        if (!ctx.isReadSnapshotResolved()) {
            return targetHead;
        }
        long readSnapshotId = ctx.getReadSnapshotId();
        if (readSnapshotId < 0) {
            // An explicit empty read must conflict with any snapshot created before beginWrite.
            if (targetHead != null) {
                throw new DorisConnectorException("Iceberg table " + tableName
                        + " changed after the statement read an empty snapshot");
            }
            // Keep the empty generation pinned across Transactions.newTransaction(), whose refresh may
            // otherwise adopt a first snapshot committed between the guard and transaction creation.
            return readSnapshotId;
        }
        if (targetHead == null || !isAncestorOfTarget(readSnapshotId, targetHead)) {
            throw new DorisConnectorException("Read snapshot " + readSnapshotId
                    + " is not an ancestor of the target branch for Iceberg table " + tableName);
        }
        return readSnapshotId;
    }

    private boolean isAncestorOfTarget(long ancestorId, long targetHeadId) {
        Long snapshotId = targetHeadId;
        while (snapshotId != null) {
            if (snapshotId == ancestorId) {
                return true;
            }
            Snapshot snapshot = table.snapshot(snapshotId);
            if (snapshot == null) {
                return false;
            }
            snapshotId = snapshot.parentId();
        }
        return false;
    }

    @Override
    public long getTransactionId() {
        return transactionId;
    }

    @Override
    public void addCommitData(byte[] commitFragment) {
        TIcebergCommitData data = new TIcebergCommitData();
        try {
            new TDeserializer(new TBinaryProtocol.Factory()).deserialize(data, commitFragment);
        } catch (TException e) {
            throw new DorisConnectorException("failed to deserialize Iceberg commit data", e);
        }
        synchronized (this) {
            checkCommitLocation(data);
            commitDataList.add(data);
        }
    }

    /**
     * Registers a raw data location a sink of this write carries ({@code TIcebergTableSink.original_output_path}
     * or {@code TIcebergDeleteSink.table_location}): BE writes the sink's files under the normalized form of it
     * and must report them under it. Called by planWrite for every sink it builds.
     */
    void addCommitLocation(String location) {
        if (location == null || location.isEmpty()) {
            throw new DorisConnectorException("An iceberg sink must carry the raw location it commits files under");
        }
        synchronized (this) {
            commitLocations.add(location);
        }
    }

    void bindFileSortOrder(SortOrder order) {
        synchronized (beginLock) {
            if (fileSortOrderBound) {
                Preconditions.checkState(fileSortOrder.orderId() == order.orderId() && fileSortOrder.sameOrder(order),
                        "Iceberg transaction %s file sort order changed between write groups", transactionId);
            } else {
                fileSortOrder = order;
                fileSortOrderBound = true;
            }
        }
    }

    /**
     * Rejects a fragment whose file is not recorded under a location a sink of this write carries. BE writes
     * through the normalized location (s3://b/db/t/data for an oss:// table) and must report the table's own
     * form (oss://b/db/t/data/x.parquet): Iceberg metadata, other engines and {@link #rollback} resolve the
     * reported path with the table's file system, so the s3:// form names a file no other engine can open, and
     * nothing failed when delete files were committed that way. Throwing here makes FE reject the report: the
     * statement fails and BE deletes the files under the paths it wrote them at.
     */
    private void checkCommitLocation(TIcebergCommitData data) {
        String path = data.getFilePath();
        if (path != null) {
            for (String location : commitLocations) {
                if (path.startsWith(location.endsWith("/") ? location : location + "/")) {
                    return;
                }
            }
        }
        throw new DorisConnectorException("Iceberg commit data reports file " + path
                + " outside the locations its sinks commit files under: " + commitLocations);
    }

    /**
     * O5-2: stashes the engine-extracted target-only write constraint (neutral form). It is converted to an
     * iceberg {@link Expression} lazily at commit time ({@link #buildWriteConstraintExpression}) — the table
     * schema needed by {@link IcebergPredicateConverter} is only available after {@link #beginWrite}, and the
     * engine calls this at plan time, before begin. Mirrors legacy
     * {@code IcebergTransaction.setConflictDetectionFilter}, except the connector receives the neutral
     * predicate (not an already-converted iceberg expression).
     */
    @Override
    public void applyWriteConstraint(ConnectorPredicate targetOnlyFilter) {
        this.writeConstraint = targetOnlyFilter;
    }

    /**
     * REWRITE: registers original data files to remove (the rewrite execution half feeds it one bin-packed
     * group at a time — {@code RewriteDataGroup.getDataFiles()}). Accumulates across calls. Ported from legacy
     * {@code IcebergTransaction.updateRewriteFiles}; package-visible because the rewrite coordinator lives in
     * the connector (fe-core cannot traffic in iceberg {@code DataFile}). Live since the iceberg SPI cutover.
     */
    void updateRewriteFiles(List<DataFile> originalFiles) {
        synchronized (filesToDelete) {
            filesToDelete.addAll(originalFiles);
        }
    }

    /**
     * Neutral SPI front for {@link #updateRewriteFiles}: the engine rewrite driver registers the source data
     * files to replace by their RAW paths (it holds only neutral {@code String} paths from its bin-packed
     * groups — fe-core cannot hand us iceberg {@code DataFile} objects across the connector wall). We re-derive
     * the matching {@code DataFile}s from the table at the pinned OCC snapshot ({@link #startingSnapshotId},
     * captured at {@link #beginWrite}), mirroring {@link #commitReplaceTxn}'s {@code planFiles()} re-scan and the
     * commit-time re-derive used on the delete seam. Fails loud if any registered path is absent at the pinned
     * snapshot (the plan is stale / the table moved since planning), so a rewrite never silently drops a file.
     */
    @Override
    public void registerRewriteSourceFiles(Set<String> dataFilePaths) {
        if (dataFilePaths == null || dataFilePaths.isEmpty()) {
            return;
        }
        if (table == null) {
            // The re-derive below scans the table at the pinned OCC snapshot, both of which beginWrite loads.
            // The distributed rewrite driver must register the source files only after at least one group's
            // write has begun the (shared) transaction. Fail loud rather than NPE on table.newScan().
            throw new DorisConnectorException("registerRewriteSourceFiles called before the rewrite "
                    + "transaction began (no group write has loaded the table yet)");
        }
        Set<String> wanted = new HashSet<>(dataFilePaths);
        Map<String, DataFile> matched = new HashMap<>();
        try {
            // The pinned-snapshot re-scan reads the manifest list + manifests (remote IO), so it must run
            // under the FE-injected auth context (Kerberos UGI), mirroring commit()'s manifest scan.
            context.executeAuthenticated(() -> {
                TableScan scan = table.newScan();
                if (startingSnapshotId >= 0) {
                    scan = scan.useSnapshot(startingSnapshotId);
                }
                try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
                    for (FileScanTask task : tasks) {
                        DataFile file = task.file();
                        String path = file.path().toString();
                        if (wanted.contains(path)) {
                            // planFiles() may split one data file across several tasks; dedupe by path.
                            matched.putIfAbsent(path, file);
                        }
                    }
                }
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to resolve rewrite source files: " + e.getMessage(), e);
        }
        if (matched.size() != wanted.size()) {
            throw new DorisConnectorException("Rewrite source file resolution mismatch: registered "
                    + wanted.size() + " paths but matched " + matched.size() + " data files at snapshot "
                    + startingSnapshotId + " (the table changed since planning?)");
        }
        updateRewriteFiles(new ArrayList<>(matched.values()));
    }

    /**
     * Affected-row count for the statement, ported verbatim from legacy
     * {@code IcebergTransaction.getUpdateCnt}: prefer {@code affected_rows} over {@code row_count}, split
     * data-file rows from delete-file rows (position deletes / deletion vectors), and return the data
     * rows when present, else the delete rows. For UPDATE/MERGE the data rows already equal the affected
     * rows; the internal position deletes must not be double-counted.
     */
    @Override
    public long getUpdateCnt() {
        long dataRows = 0;
        long deleteRows = 0;
        for (TIcebergCommitData commitData : commitDataList) {
            long affectedRows = commitData.isSetAffectedRows()
                    ? commitData.getAffectedRows()
                    : commitData.getRowCount();
            if (commitData.isSetFileContent()
                    && (commitData.getFileContent() == TFileContent.POSITION_DELETES
                    || commitData.getFileContent() == TFileContent.DELETION_VECTOR)) {
                deleteRows += affectedRows;
            } else {
                dataRows += affectedRows;
            }
        }
        return dataRows > 0 ? dataRows : deleteRows;
    }

    @Override
    public String profileLabel() {
        return "ICEBERG";
    }

    @Override
    public void commit() {
        if (transaction == null) {
            throw new DorisConnectorException("no active iceberg transaction to commit");
        }
        try {
            // Build the SDK operation (manifest scan hits the remote metastore) and flush it, both under the
            // FE-injected auth context (Kerberos UGI), mirroring legacy finish*/commitTransaction.
            context.executeAuthenticated(() -> {
                try {
                    buildPendingOperation();
                } catch (RuntimeException stagingFailure) {
                    // Pending updates only change this SDK transaction. No catalog commit has been attempted.
                    if (writeOperation == WriteOperation.REWRITE) {
                        deleteUncommittedRewriteFiles();
                    }
                    throw stagingFailure;
                }
                try {
                    transaction.commitTransaction();
                } catch (RewriteValidationFailure rejected) {
                    // Iceberg retries explicit commit conflicts only. An unknown outcome cannot precede this check.
                    deleteUncommittedRewriteFiles();
                    throw (DorisConnectorException) rejected.getCause();
                }
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to commit iceberg transaction: " + e.getMessage(), e);
        }
    }

    /** Dispatches the accumulated commit fragments onto the SDK operation for {@link #writeOperation}. */
    private void buildPendingOperation() {
        validatePinnedWriterMetadata();
        switch (writeOperation) {
            case INSERT:
                commitAppendTxn(buildDataWriteResults());
                break;
            case OVERWRITE:
                if (staticPartitionOverwrite) {
                    commitStaticPartitionOverwrite(buildDataWriteResults());
                } else if (wholeTableOverwrite) {
                    commitWholeTableOverwrite(buildDataWriteResults());
                } else {
                    commitReplaceTxn(buildDataWriteResults());
                }
                break;
            case DELETE:
                updateManifestAfterDelete();
                break;
            case UPDATE:
            case MERGE:
                updateManifestAfterMerge();
                break;
            case REWRITE:
                commitRewriteTxn();
                break;
            default:
                throw new DorisConnectorException("Unsupported iceberg write operation: " + writeOperation);
        }
    }

    private List<WriteResult> buildDataWriteResults() {
        if (commitDataList.isEmpty()) {
            return Collections.emptyList();
        }
        WriteResult writeResult = writeSchemaContext == null
                ? IcebergWriterHelper.convertToWriterResult(transaction.table(), fileSortOrder, commitDataList, zone)
                : IcebergWriterHelper.convertToWriterResult(writeSchemaContext, fileSortOrder, commitDataList, zone);
        List<WriteResult> results = new ArrayList<>(1);
        results.add(writeResult);
        return results;
    }

    /**
     * REWRITE ({@code rewrite_data_files}): atomically replace the original data files ({@link #filesToDelete},
     * fed by {@link #updateRewriteFiles}) with the newly written compacted files via the SDK
     * {@link RewriteFiles} op, guarded by {@code validateFromSnapshot(startingSnapshotId)} (OCC). The new files
     * arrive on the shared {@link #commitDataList} channel and are materialized here. Ported from legacy
     * {@code IcebergTransaction.finishRewrite} &rarr; {@code updateManifestAfterRewrite}, folded into
     * {@code commit()} because the unified {@link ConnectorTransaction} exposes only {@code commit()} (mirroring
     * how INSERT folded {@code finishInsert} into {@code commitAppendTxn}). When there is nothing to delete and
     * nothing to add, the op is skipped — the empty SDK transaction still flushes (legacy :248-251).
     *
     * <p>Unlike legacy {@code updateManifestAfterRewrite:258}, the {@code scanManifestsWith(threadPool)}
     * manifest-scan parallelism is dropped, matching the connector's append path ({@link #commitAppendTxn}
     * also drops it) — a perf-only divergence registered in the deviations log (DV-T06r-scanpool).</p>
     */
    private void commitRewriteTxn() {
        convertCommitDataToFilesToAdd();
        if (filesToDelete.isEmpty() && filesToAdd.isEmpty()) {
            return;
        }
        RewriteFiles rewriteFiles = transaction.newRewrite();
        rewriteFiles = rewriteFiles.validateFromSnapshot(startingSnapshotId);
        for (DataFile dataFile : filesToDelete) {
            rewriteFiles.deleteFile(dataFile);
        }
        for (DataFile dataFile : filesToAdd) {
            rewriteFiles.addFile(dataFile);
        }
        rewriteFiles.commit();
    }

    /**
     * Materializes the BE-reported commit fragments into {@link #filesToAdd} through the same {@link WriteResult}
     * helper INSERT uses (legacy {@code IcebergTransaction.convertCommitDataListToDataFilesToAdd}). No-op when no
     * fragments were reported (an empty rewrite, or a group whose write produced nothing).
     */
    private void convertCommitDataToFilesToAdd() {
        if (commitDataList.isEmpty()) {
            return;
        }
        WriteResult writeResult = IcebergWriterHelper.convertToWriterResult(
                writeSchemaContext, fileSortOrder, commitDataList, zone, true);
        synchronized (filesToAdd) {
            filesToAdd.addAll(Arrays.asList(writeResult.dataFiles()));
        }
    }

    private void commitAppendTxn(List<WriteResult> pendingResults) {
        AppendFiles appendFiles = transaction.newAppend();
        if (branchName != null) {
            appendFiles = appendFiles.toBranch(branchName);
        }
        for (WriteResult result : pendingResults) {
            Preconditions.checkState(result.referencedDataFiles().length == 0,
                    "Should have no referenced data files for append.");
            Arrays.stream(result.dataFiles()).forEach(appendFiles::appendFile);
        }
        appendFiles.commit();
    }

    /**
     * {@code iceberg_partition_overwrite_mode = static}: a bare {@code INSERT OVERWRITE TABLE t} (no PARTITION
     * clause) clears the whole table and then adds the new files, whatever partition spec the existing files
     * were written with. Mirrors Iceberg Spark's default ({@code partitionOverwriteMode=static}), which maps an
     * always-true overwrite to {@link OverwriteFiles#overwriteByRowFilter} with {@code alwaysTrue}. Unlike
     * {@link ReplacePartitions} - which only drops files whose own {@code (specId, partition)} tuple matches -
     * a row filter is spec-agnostic, so data written before a partition-spec evolution is removed as well. With
     * no written data at all this simply empties the table, matching Spark's static mode.
     */
    private void commitWholeTableOverwrite(List<WriteResult> pendingResults) {
        OverwriteFiles overwriteFiles = transaction.newOverwrite();
        if (branchName != null) {
            overwriteFiles = overwriteFiles.toBranch(branchName);
        }
        overwriteFiles = overwriteFiles.overwriteByRowFilter(Expressions.alwaysTrue());
        // Clearing a table must fail if any data or delete landed after the statement's base snapshot.
        overwriteFiles = validateOverwrite(overwriteFiles, Expressions.alwaysTrue());
        for (WriteResult result : pendingResults) {
            Preconditions.checkState(result.referencedDataFiles().length == 0,
                    "Should have no referenced data files for a whole-table overwrite.");
            Arrays.stream(result.dataFiles()).forEach(overwriteFiles::addFile);
        }
        overwriteFiles.commit();
    }

    private void commitReplaceTxn(List<WriteResult> pendingResults) {
        if (pendingResults.isEmpty()) {
            // such as : insert overwrite table `dst_tb` select * from `empty_tb`
            // 1. if dst_tb is a partitioned table, it returns directly.
            // 2. if dst_tb is an unpartitioned table, the `dst_tb` table is emptied.
            PartitionSpec pinnedSpec = writeSchemaContext == null
                    ? transaction.table().spec() : writeSchemaContext.getPartitionSpec();
            if (!pinnedSpec.isPartitioned()) {
                OverwriteFiles overwriteFiles = transaction.newOverwrite();
                if (branchName != null) {
                    overwriteFiles = overwriteFiles.toBranch(branchName);
                }
                // Clearing a table must fail if any data or delete landed after the statement's base snapshot.
                overwriteFiles = validateOverwrite(overwriteFiles, Expressions.alwaysTrue());
                TableScan overwriteScan = table.newScan();
                if (branchName != null) {
                    overwriteScan = overwriteScan.useRef(branchName);
                }
                try (CloseableIterable<FileScanTask> fileScanTasks = overwriteScan.planFiles()) {
                    OverwriteFiles finalOverwriteFiles = overwriteFiles;
                    fileScanTasks.forEach(f -> finalOverwriteFiles.deleteFile(f.file()));
                } catch (IOException e) {
                    throw new DorisConnectorException("Failed to scan files for overwrite: " + e.getMessage(), e);
                }
                overwriteFiles.commit();
            }
            return;
        }

        ReplacePartitions appendPartitionOp = transaction.newReplacePartitions();
        if (branchName != null) {
            appendPartitionOp = appendPartitionOp.toBranch(branchName);
        }
        // Partition replacement must preserve concurrent files instead of deleting or reviving them silently.
        if (baseSnapshotId != null) {
            appendPartitionOp = appendPartitionOp.validateFromSnapshot(baseSnapshotId);
        }
        appendPartitionOp = appendPartitionOp.validateNoConflictingData().validateNoConflictingDeletes();
        for (WriteResult result : pendingResults) {
            Preconditions.checkState(result.referencedDataFiles().length == 0,
                    "Should have no referenced data files.");
            Arrays.stream(result.dataFiles()).forEach(appendPartitionOp::addFile);
        }
        appendPartitionOp.commit();
    }

    /**
     * INSERT OVERWRITE ... PARTITION(col=val, ...): overwrite only the matching partitions via
     * {@code OverwriteFiles.overwriteByRowFilter}.
     */
    private void commitStaticPartitionOverwrite(List<WriteResult> pendingResults) {
        Preconditions.checkState(writeSchemaContext != null,
                "Static partition overwrite requires pinned Iceberg writer metadata");
        PartitionSpec spec = writeSchemaContext.getPartitionSpec();
        Schema schema = writeSchemaContext.getSchema();

        Expression partitionFilter = buildPartitionFilter(staticPartitionValues, spec, schema);

        OverwriteFiles overwriteFiles = transaction.newOverwrite();
        if (branchName != null) {
            overwriteFiles = overwriteFiles.toBranch(branchName);
        }
        overwriteFiles = overwriteFiles.overwriteByRowFilter(partitionFilter);
        overwriteFiles = validateOverwrite(overwriteFiles, partitionFilter);

        for (WriteResult result : pendingResults) {
            Preconditions.checkState(result.referencedDataFiles().length == 0,
                    "Should have no referenced data files for static partition overwrite.");
            Arrays.stream(result.dataFiles()).forEach(overwriteFiles::addFile);
        }
        overwriteFiles.commit();
    }

    private OverwriteFiles validateOverwrite(OverwriteFiles overwriteFiles, Expression conflictFilter) {
        overwriteFiles = overwriteFiles.conflictDetectionFilter(conflictFilter);
        if (baseSnapshotId != null) {
            overwriteFiles = overwriteFiles.validateFromSnapshot(baseSnapshotId);
        }
        return overwriteFiles.validateNoConflictingData().validateNoConflictingDeletes();
    }

    /**
     * Build an iceberg {@link Expression} from the static partition key-value pairs. Identity partitions
     * require the SOURCE column name (not the partition field name) in the expression.
     */
    private Expression buildPartitionFilter(Map<String, String> staticPartitions, PartitionSpec spec,
            Schema schema) {
        if (staticPartitions == null || staticPartitions.isEmpty()) {
            return Expressions.alwaysTrue();
        }

        Set<Integer> unsafeNanosFields = IcebergPredicateConverter.unsafeNanosFields(transaction.table(), schema);
        List<Expression> predicates = new ArrayList<>();
        Set<String> unmatchedFields = new HashSet<>(staticPartitions.keySet());
        for (PartitionField field : spec.fields()) {
            String partitionColName = field.name();
            if (staticPartitions.containsKey(partitionColName)) {
                unmatchedFields.remove(partitionColName);
                String partitionValueStr = staticPartitions.get(partitionColName);
                Types.NestedField sourceField = schema.findField(field.sourceId());
                if (sourceField == null) {
                    throw new DorisConnectorException(String.format(
                            "Source field not found for partition field: %s", partitionColName));
                }
                Object partitionValue = IcebergPartitionUtils.parsePartitionValueFromString(
                        partitionValueStr, sourceField.type(), zone);
                // Dropping an unsafe deletion predicate would widen the overwrite to other partitions.
                if (partitionValue != null && unsafeNanosFields.contains(sourceField.fieldId())) {
                    throw new DorisConnectorException(
                            "Cannot overwrite timestamp_ns partition with historical DATE bounds: "
                                    + sourceField.name());
                }
                predicates.add(identityPartitionPredicate(sourceField, partitionValue));
            }
        }

        // A stale nonempty static spec must never widen into an always-true full-table overwrite.
        if (!unmatchedFields.isEmpty()) {
            throw new DorisConnectorException("Static partition field does not match the current Iceberg spec: "
                    + unmatchedFields);
        }
        Expression result = predicates.get(0);
        for (int i = 1; i < predicates.size(); i++) {
            result = Expressions.and(result, predicates.get(i));
        }
        return result;
    }

    /**
     * {@code sourceCol = value} for one identity partition key, or the unary predicate the value demands.
     *
     * <p>A NaN cannot be an iceberg literal at all — {@code Literals.from} throws "Cannot create expression
     * literal from NaN", and iceberg models it only through {@code isNaN}/{@code notNaN}. Meanwhile
     * {@link IcebergPartitionUtils#parsePartitionValueFromString} deliberately parses Doris's {@code nan}
     * spelling into {@link Double#NaN}, so a FLOAT/DOUBLE identity partition holding NaN used to abort the
     * whole commit ("Failed to commit iceberg transaction: Cannot create expression literal from NaN") on
     * both paths that build this predicate: DELETE/UPDATE/MERGE conflict detection and
     * {@code INSERT OVERWRITE ... PARTITION(d='nan')}.
     */
    private static Expression identityPartitionPredicate(Types.NestedField sourceField, Object value) {
        String sourceColName = sourceField.name();
        if (value == null) {
            return Expressions.isNull(sourceColName);
        }
        if ((value instanceof Double || value instanceof Float)
                && Double.isNaN(((Number) value).doubleValue())) {
            return Expressions.isNaN(sourceColName);
        }
        if (sourceField.type().typeId() == TypeID.TIMESTAMP_NANO) {
            // Partition values are already nanos; a raw Long would be rebound as microseconds.
            return Expressions.equal(sourceColName, Expressions.nanos((Long) value));
        }
        return Expressions.equal(sourceColName, value);
    }

    /**
     * DELETE: commit position-delete files via {@link RowDelta}, guarded by the optimistic conflict-detection
     * validation suite ({@link #applyRowDeltaValidations}) and — on a V3 table — the deletion-vector
     * "rewrite previous delete files" {@code removeDeletes}. Ported from legacy
     * {@code IcebergTransaction.updateManifestAfterDelete}.
     */
    private void updateManifestAfterDelete() {
        FileFormat fileFormat = writeSchemaContext == null
                ? IcebergWriterHelper.getFileFormat(transaction.table())
                : writeSchemaContext.getFileFormat();
        if (commitDataList.isEmpty()) {
            return;
        }
        List<DeleteFile> deleteFiles = convertCommitDataToDeleteFiles(fileFormat, commitDataList);
        List<DeleteFile> rewrittenDeleteFiles = shouldRewritePreviousDeleteFiles()
                ? collectRewrittenDeleteFiles(commitDataList)
                : Collections.emptyList();
        if (deleteFiles.isEmpty()) {
            return;
        }
        RowDelta rowDelta = transaction.newRowDelta();
        applyRowDeltaValidations(rowDelta, transaction.table(), commitDataList,
                collectReferencedDataFiles(commitDataList));
        for (DeleteFile deleteFile : deleteFiles) {
            rowDelta.addDeletes(deleteFile);
        }
        for (DeleteFile deleteFile : rewrittenDeleteFiles) {
            rowDelta.removeDeletes(deleteFile);
        }
        rowDelta.commit();
    }

    /**
     * UPDATE/MERGE: commit data + position-delete files via a single {@link RowDelta}, guarded by the
     * conflict-detection validation suite and V3 deletion-vector {@code removeDeletes}. Ported from legacy
     * {@code IcebergTransaction.updateManifestAfterMerge}.
     */
    private void updateManifestAfterMerge() {
        if (commitDataList.isEmpty()) {
            return;
        }
        FileFormat fileFormat = writeSchemaContext == null
                ? IcebergWriterHelper.getFileFormat(transaction.table())
                : writeSchemaContext.getFileFormat();

        List<TIcebergCommitData> dataCommitData = new ArrayList<>();
        List<TIcebergCommitData> deleteCommitData = new ArrayList<>();
        for (TIcebergCommitData commitData : commitDataList) {
            if (commitData.isSetFileContent()
                    && (commitData.getFileContent() == TFileContent.POSITION_DELETES
                    || commitData.getFileContent() == TFileContent.DELETION_VECTOR)) {
                deleteCommitData.add(commitData);
            } else {
                dataCommitData.add(commitData);
            }
        }

        List<DataFile> dataFiles = new ArrayList<>();
        if (!dataCommitData.isEmpty()) {
            WriteResult writeResult = writeSchemaContext == null
                    ? IcebergWriterHelper.convertToWriterResult(
                            transaction.table(), fileSortOrder, dataCommitData, zone)
                    : IcebergWriterHelper.convertToWriterResult(
                            writeSchemaContext, fileSortOrder, dataCommitData, zone);
            dataFiles.addAll(Arrays.asList(writeResult.dataFiles()));
        }

        List<DeleteFile> deleteFiles = convertCommitDataToDeleteFiles(fileFormat, deleteCommitData);
        List<DeleteFile> rewrittenDeleteFiles = shouldRewritePreviousDeleteFiles()
                ? collectRewrittenDeleteFiles(deleteCommitData)
                : Collections.emptyList();
        if (dataFiles.isEmpty() && deleteFiles.isEmpty()) {
            return;
        }

        RowDelta rowDelta = transaction.newRowDelta();
        // Conflict filter spans the whole statement (commitDataList); referenced data files come from the
        // delete fragments only (legacy IcebergTransaction.updateManifestAfterMerge:490-491).
        applyRowDeltaValidations(rowDelta, transaction.table(), commitDataList,
                collectReferencedDataFiles(deleteCommitData));
        for (DataFile dataFile : dataFiles) {
            rowDelta.addRows(dataFile);
        }
        for (DeleteFile deleteFile : deleteFiles) {
            rowDelta.addDeletes(deleteFile);
        }
        for (DeleteFile deleteFile : rewrittenDeleteFiles) {
            rowDelta.removeDeletes(deleteFile);
        }
        rowDelta.commit();
    }

    /**
     * Group the delete commit fragments by their partition spec id (delete files may belong to an older spec
     * after partition evolution) and convert each group with its own {@link PartitionSpec}. A fragment with no
     * spec id is only valid for an unpartitioned table.
     */
    private List<DeleteFile> convertCommitDataToDeleteFiles(FileFormat fileFormat,
            List<TIcebergCommitData> commitData) {
        if (commitData.isEmpty()) {
            return Collections.emptyList();
        }

        PartitionSpec currentSpec = transaction.table().spec();
        Map<Integer, PartitionSpec> specsById = transaction.table().specs();
        Map<Integer, List<TIcebergCommitData>> commitDataBySpecId = new HashMap<>();
        List<TIcebergCommitData> missingSpecId = new ArrayList<>();

        for (TIcebergCommitData data : commitData) {
            if (data.isSetPartitionSpecId()) {
                commitDataBySpecId.computeIfAbsent(data.getPartitionSpecId(), k -> new ArrayList<>()).add(data);
            } else {
                missingSpecId.add(data);
            }
        }

        if (!missingSpecId.isEmpty()) {
            Preconditions.checkState(!currentSpec.isPartitioned(),
                    "Missing partition spec id for delete files in partitioned table %s",
                    transaction.table().name());
            commitDataBySpecId.computeIfAbsent(currentSpec.specId(), k -> new ArrayList<>()).addAll(missingSpecId);
        }

        List<DeleteFile> deleteFiles = new ArrayList<>();
        for (Map.Entry<Integer, List<TIcebergCommitData>> entry : commitDataBySpecId.entrySet()) {
            int specId = entry.getKey();
            PartitionSpec spec = specsById.get(specId);
            Preconditions.checkState(spec != null,
                    "Unknown partition spec id %s for delete files in table %s",
                    specId, transaction.table().name());
            deleteFiles.addAll(IcebergWriterHelper.convertToDeleteFiles(fileFormat, spec, entry.getValue(), zone));
        }
        return deleteFiles;
    }

    private Long getSnapshotIdIfPresent(Table icebergTable) {
        if (icebergTable == null || icebergTable.currentSnapshot() == null) {
            return null;
        }
        return icebergTable.currentSnapshot().snapshotId();
    }

    // ─────────────────── commit-time conflict-detection validation suite (legacy :655-784) ───────────────────

    /**
     * Applies the optimistic conflict-detection validation suite onto the {@link RowDelta} before it commits,
     * ported verbatim from legacy {@code IcebergTransaction.applyRowDeltaValidations}: pin the base snapshot,
     * set the conflict-detection filter (O5-2 write constraint AND identity-partition filter), and — at the
     * serializable isolation level — validate against conflicting data/delete files and referenced data files.
     */
    private void applyRowDeltaValidations(RowDelta rowDelta, Table icebergTable,
            List<TIcebergCommitData> commitData, List<String> referencedDataFiles) {
        applyBaseSnapshotValidation(rowDelta);
        applyConflictDetectionFilter(rowDelta, icebergTable, commitData);
        if (rowLevelIsolationLevel == IsolationLevel.SERIALIZABLE) {
            rowDelta.validateNoConflictingDataFiles();
        }
        rowDelta.validateDeletedFiles();
        rowDelta.validateNoConflictingDeleteFiles();
        if (!referencedDataFiles.isEmpty()) {
            rowDelta.validateDataFilesExist(referencedDataFiles);
        }
    }

    private void applyBaseSnapshotValidation(RowDelta rowDelta) {
        if (baseSnapshotId != null) {
            rowDelta.validateFromSnapshot(baseSnapshotId);
        }
    }

    private void applyConflictDetectionFilter(RowDelta rowDelta, Table icebergTable,
            List<TIcebergCommitData> commitData) {
        Optional<Expression> queryFilter = buildWriteConstraintExpression(icebergTable);
        Optional<Expression> partitionFilter = buildConflictDetectionFilter(icebergTable, commitData);
        Optional<Expression> combined = combineConflictDetectionFilters(queryFilter, partitionFilter);
        combined.ifPresent(rowDelta::conflictDetectionFilter);
    }

    /**
     * O5-2: converts the stashed neutral {@link ConnectorPredicate} into an iceberg {@link Expression} using
     * the connector's {@link IcebergPredicateConverter} (P6.2-T02). Done lazily here because the table schema
     * is only available after {@link #beginWrite}. The converter flattens the top-level AND and drops any
     * unconvertible conjunct — which only ever <i>widens</i> the conflict-detection filter (more conservative,
     * never missing a real conflict), see design DV-T05-c.
     */
    Optional<Expression> buildWriteConstraintExpression(Table icebergTable) {
        if (writeConstraint == null || writeConstraint.getExpression() == null || icebergTable == null) {
            return Optional.empty();
        }
        ConnectorExpression expr = writeConstraint.getExpression();
        // conflictMode=true: build the iceberg expression for write-time conflict detection (O5-2), whose
        // matrix is a conservative port of legacy convertPredicateToIcebergExpression (IS NULL / BETWEEN /
        // same-column OR / NOT(IS NULL); drops NE / cross-column OR) — different from scan pushdown.
        List<Expression> converted =
                IcebergPredicateConverter.forTable(icebergTable, icebergTable.schema(), zone,
                        IcebergPredicateConverter.Mode.CONFLICT).convert(expr);
        if (converted.isEmpty()) {
            return Optional.empty();
        }
        Expression combined = converted.get(0);
        for (int i = 1; i < converted.size(); i++) {
            combined = Expressions.and(combined, converted.get(i));
        }
        return Optional.of(combined);
    }

    private Optional<Expression> combineConflictDetectionFilters(Optional<Expression> queryFilter,
            Optional<Expression> partitionFilter) {
        if (queryFilter.isPresent() && partitionFilter.isPresent()) {
            return Optional.of(Expressions.and(queryFilter.get(), partitionFilter.get()));
        }
        return queryFilter.isPresent() ? queryFilter : partitionFilter;
    }

    /**
     * Builds the commit-time identity-partition filter from the partition values carried by the commit
     * fragments: an OR over each fragment's per-partition AND of {@code col = value} (or {@code isNull}).
     * Only when every partition transform is identity and every fragment matches the current spec; otherwise
     * empty (no narrowing). Ported from legacy {@code IcebergTransaction.buildConflictDetectionFilter}.
     */
    private Optional<Expression> buildConflictDetectionFilter(Table icebergTable,
            List<TIcebergCommitData> commitData) {
        if (icebergTable == null || commitData == null || commitData.isEmpty()) {
            return Optional.empty();
        }

        PartitionSpec spec = icebergTable.spec();
        if (!spec.isPartitioned()) {
            return Optional.empty();
        }
        if (!areAllIdentityPartitions(spec)) {
            return Optional.empty();
        }

        Schema schema = icebergTable.schema();
        Set<Integer> unsafeNanosFields = IcebergPredicateConverter.unsafeNanosFields(icebergTable, schema);
        int currentSpecId = spec.specId();

        Expression combined = null;
        for (TIcebergCommitData data : commitData) {
            if (data.isSetPartitionSpecId() && data.getPartitionSpecId() != currentSpecId) {
                return Optional.empty();
            }
            if (!data.isSetPartitionSpecId() && spec.isPartitioned()) {
                return Optional.empty();
            }

            List<String> partitionValues = IcebergWriterHelper.extractPartitionValues(data);
            if (partitionValues.isEmpty() || partitionValues.size() != spec.fields().size()) {
                return Optional.empty();
            }

            Expression partitionExpr = buildIdentityPartitionExpression(
                    spec, schema, partitionValues, unsafeNanosFields);
            if (partitionExpr == null) {
                return Optional.empty();
            }
            combined = combined == null ? partitionExpr : Expressions.or(combined, partitionExpr);
        }
        return combined == null ? Optional.empty() : Optional.of(combined);
    }

    private boolean areAllIdentityPartitions(PartitionSpec spec) {
        for (PartitionField field : spec.fields()) {
            if (!field.transform().isIdentity()) {
                return false;
            }
        }
        return true;
    }

    private Expression buildIdentityPartitionExpression(PartitionSpec spec, Schema schema,
            List<String> partitionValues, Set<Integer> unsafeNanosFields) {
        Expression expression = null;
        List<PartitionField> fields = spec.fields();
        for (int i = 0; i < fields.size(); i++) {
            PartitionField field = fields.get(i);
            Types.NestedField sourceField = schema.findField(field.sourceId());
            if (sourceField == null) {
                return null;
            }
            String valueStr = partitionValues.get(i);
            Object value = IcebergPartitionUtils.parsePartitionValueFromString(valueStr, sourceField.type(), zone);
            // Conflict detection may widen, but must never miss files with retained DATE metrics.
            if (value != null && unsafeNanosFields.contains(sourceField.fieldId())) {
                continue;
            }
            Expression predicate = identityPartitionPredicate(sourceField, value);
            expression = expression == null ? predicate : Expressions.and(expression, predicate);
        }
        return expression;
    }

    IsolationLevel resolveIsolationLevel(Table icebergTable, WriteOperation operation) {
        String property;
        String defaultLevel;
        switch (operation) {
            case DELETE:
                property = TableProperties.DELETE_ISOLATION_LEVEL;
                defaultLevel = TableProperties.DELETE_ISOLATION_LEVEL_DEFAULT;
                break;
            case UPDATE:
                property = TableProperties.UPDATE_ISOLATION_LEVEL;
                defaultLevel = TableProperties.UPDATE_ISOLATION_LEVEL_DEFAULT;
                break;
            case MERGE:
                property = TableProperties.MERGE_ISOLATION_LEVEL;
                defaultLevel = TableProperties.MERGE_ISOLATION_LEVEL_DEFAULT;
                break;
            default:
                throw new IllegalArgumentException(
                        "Unsupported iceberg row-level write operation: " + operation);
        }
        // Standard per-operation settings take precedence; existing legacy-only tables retain their
        // configured isolation until they migrate. Parse only the selected value, including invalid ones.
        Map<String, String> properties = icebergTable.properties();
        String level = properties.getOrDefault(property,
                properties.getOrDefault(LEGACY_DELETE_ISOLATION_LEVEL, defaultLevel));
        return IsolationLevel.fromName(level);
    }

    // ─────────────────── V3 deletion-vector "rewrite previous delete files" (legacy :786-851) ───────────────────

    boolean shouldRewritePreviousDeleteFiles() {
        return table != null && formatVersion(table) >= 3;
    }

    /**
     * Reads the real table format version, mirroring {@code IcebergConnectorMetadata.getFormatVersion} /
     * legacy {@code IcebergUtils.getFormatVersion}: from a {@link BaseTable}'s current metadata when
     * available, else from the {@code format-version} table property, defaulting to 2.
     */
    private static int formatVersion(Table table) {
        int formatVersion = 2;
        if (table instanceof BaseTable) {
            formatVersion = ((BaseTable) table).operations().current().formatVersion();
        } else if (table != null && table.properties() != null) {
            String version = table.properties().get(TableProperties.FORMAT_VERSION);
            if (version != null) {
                try {
                    formatVersion = Integer.parseInt(version);
                } catch (NumberFormatException ignored) {
                    // keep the default
                }
            }
        }
        return formatVersion;
    }

    /**
     * Collects the old file-scoped delete files to {@code removeDeletes} from the V3 deletion-vector RowDelta,
     * re-derived at commit time (Trino-style, mirroring {@code DefaultDeletionVectorWriter
     * .getExistingDeletesByMetadataOnly}): a metadata-only read of the base snapshot's delete manifests, keyed by
     * the data-file paths this commit touched ({@link TIcebergCommitData#getReferencedDataFilePath}). The old
     * file-scoped deletes (legacy file-scoped position deletes + V3 deletion vectors) referencing those data
     * files are exactly the ones a V3 commit must remove so each data file keeps at most one deletion file.
     * Deduped by {@link #buildDeleteFileDedupKey}.
     *
     * <p>Unlike legacy {@code IcebergTransaction.collectRewrittenDeleteFiles} (which looked the old files up in a
     * scan-time map fed from the read plan), this reads them from the write-time {@link #baseSnapshotId} the
     * RowDelta validates against, so the removed deletes are snapshot-consistent with the commit by construction
     * (no read-vs-write snapshot skew). Post-flip deviation DV-S2-rederive: iceberg is a plugin-driven type
     * since the SPI flip, so this commit path is live.</p>
     */
    List<DeleteFile> collectRewrittenDeleteFiles(List<TIcebergCommitData> deleteCommitData) {
        if (deleteCommitData == null || deleteCommitData.isEmpty() || baseSnapshotId == null || table == null) {
            return Collections.emptyList();
        }
        Set<String> touchedDataFilePaths = new HashSet<>();
        for (TIcebergCommitData commitData : deleteCommitData) {
            if (commitData.isSetReferencedDataFilePath()
                    && commitData.getReferencedDataFilePath() != null
                    && !commitData.getReferencedDataFilePath().isEmpty()) {
                touchedDataFilePaths.add(commitData.getReferencedDataFilePath());
            }
        }
        if (touchedDataFilePaths.isEmpty()) {
            return Collections.emptyList();
        }
        return readExistingFileScopedDeletes(table, baseSnapshotId, touchedDataFilePaths);
    }

    /**
     * Reads the base snapshot's delete manifests (metadata-only — no data-file reads) and returns the file-scoped
     * position deletes / deletion vectors whose referenced data file is among {@code touchedDataFilePaths},
     * deduped by {@link #buildDeleteFileDedupKey}. Mirrors Trino
     * {@code DefaultDeletionVectorWriter.getExistingDeletesByMetadataOnly} (POSITION_DELETES content, file-scoped
     * only — partition-scoped deletes are never removed).
     *
     * <p>Intentional divergence from Trino: when a data file (on a v2&rarr;v3 upgraded table) carries BOTH a
     * legacy file-scoped position delete AND a deletion vector, this returns BOTH (Trino suppresses the legacy
     * file once a DV exists). Doris's BE unions the old positions from both kinds into the new DV
     * ({@code viceberg_delete_sink} load_rewritable_delete_rows), so both old files are fully superseded and both
     * must be removed — leaving the legacy file would orphan a stale delete.
     *
     * <p>Each {@link DeleteFile} is defensively copied so the returned list stays valid after the reader closes.
     */
    private List<DeleteFile> readExistingFileScopedDeletes(
            Table baseTable, long snapshotId, Set<String> touchedDataFilePaths) {
        Snapshot snapshot = baseTable.snapshot(snapshotId);
        if (snapshot == null) {
            return Collections.emptyList();
        }
        FileIO io = baseTable.io();
        Map<Integer, PartitionSpec> specsById = baseTable.specs();
        Map<String, DeleteFile> dedup = new LinkedHashMap<>();
        for (ManifestFile manifest : snapshot.deleteManifests(io)) {
            try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(manifest, io, specsById)) {
                for (DeleteFile deleteFile : reader) {
                    if (deleteFile.content() != FileContent.POSITION_DELETES
                            || !ContentFileUtil.isFileScoped(deleteFile)) {
                        continue;
                    }
                    // Use the bounds-aware ContentFileUtil accessor, consistent with the isFileScoped() gate
                    // above: a Spark-written file-scoped parquet/orc position delete carries its referenced
                    // data file in the file_path column bounds, NOT in the manifest referenced_data_file field
                    // (id 143) — only a v3 puffin DV sets that field. The raw DeleteFile.referencedDataFile()
                    // therefore returns null for such deletes, so they would pass isFileScoped() yet be dropped
                    // here, leaving the superseded parquet delete live after a v3 DELETE.
                    String referenced = ContentFileUtil.referencedDataFileLocation(deleteFile);
                    if (referenced == null || !touchedDataFilePaths.contains(referenced)) {
                        continue;
                    }
                    dedup.putIfAbsent(buildDeleteFileDedupKey(deleteFile), deleteFile.copy());
                }
            } catch (IOException e) {
                throw new DorisConnectorException(
                        "Failed to read iceberg delete manifest " + manifest.path() + ": " + e.getMessage(), e);
            }
        }
        return new ArrayList<>(dedup.values());
    }

    private String buildDeleteFileDedupKey(DeleteFile deleteFile) {
        if (deleteFile.format() == FileFormat.PUFFIN) {
            return deleteFile.path() + "#" + deleteFile.contentOffset() + "#"
                    + deleteFile.contentSizeInBytes();
        }
        return deleteFile.path().toString();
    }

    /**
     * Collects the referenced data-file paths for {@code validateDataFilesExist} from the delete/DV fragments
     * ({@code referenced_data_files} + {@code referenced_data_file_path}). Ported from legacy
     * {@code IcebergTransaction.collectReferencedDataFiles}.
     */
    List<String> collectReferencedDataFiles(List<TIcebergCommitData> commitData) {
        if (commitData == null || commitData.isEmpty()) {
            return Collections.emptyList();
        }

        List<String> referencedDataFiles = new ArrayList<>();
        for (TIcebergCommitData data : commitData) {
            if (data.isSetFileContent()
                    && data.getFileContent() != TFileContent.POSITION_DELETES
                    && data.getFileContent() != TFileContent.DELETION_VECTOR) {
                continue;
            }
            if (data.isSetReferencedDataFiles()) {
                for (String dataFile : data.getReferencedDataFiles()) {
                    if (dataFile != null && !dataFile.isEmpty()) {
                        referencedDataFiles.add(dataFile);
                    }
                }
            }
            if (data.isSetReferencedDataFilePath()
                    && data.getReferencedDataFilePath() != null
                    && !data.getReferencedDataFilePath().isEmpty()) {
                referencedDataFiles.add(data.getReferencedDataFilePath());
            }
        }
        return referencedDataFiles;
    }

    @Override
    public void rollback() {
        List<TIcebergCommitData> pending;
        synchronized (this) {
            pending = new ArrayList<>(commitDataList);
            commitDataList.clear();
        }
        Table rollbackTable = table;
        if (rollbackTable == null || pending.isEmpty()) {
            LOG.info("Iceberg transaction {} rollback called; no external files were reported.",
                    transactionId);
            return;
        }

        Set<String> paths = new HashSet<>();
        for (TIcebergCommitData data : pending) {
            if (data != null && data.isSetFilePath() && data.getFilePath() != null
                    && !data.getFilePath().isEmpty()) {
                paths.add(data.getFilePath());
            }
        }
        if (paths.isEmpty()) {
            LOG.info("Iceberg transaction {} rollback called; no external files were reported.",
                    transactionId);
            return;
        }

        try {
            context.executeAuthenticated(() -> {
                deleteUncommittedFiles(rollbackTable, paths);
                return null;
            });
            LOG.info("Iceberg transaction {} rollback attempted to delete {} reported external file(s).",
                    transactionId, paths.size());
        } catch (Exception e) {
            LOG.warn("Failed to clean reported Iceberg files for transaction {}: {}", transactionId,
                    e.getMessage());
        }
    }

    private void deleteUncommittedRewriteFiles() {
        // addCommitData has validated the paths reported by the data sinks. Exclude any registered input.
        Set<String> outputs = new HashSet<>();
        for (TIcebergCommitData fragment : commitDataList) {
            if (fragment.getFileContent() == TFileContent.DATA) {
                outputs.add(fragment.getFilePath());
            }
        }
        synchronized (filesToDelete) {
            filesToDelete.forEach(source -> outputs.remove(source.location()));
        }
        deleteUncommittedFiles(table, outputs);
    }

    /** Called while authenticated and holding the write table lease, before any possible publication. */
    private void deleteUncommittedFiles(Table writeTable, Set<String> paths) {
        for (String path : paths) {
            try {
                writeTable.io().deleteFile(path);
            } catch (Exception e) {
                // Keep cleaning the other files and preserve the original statement failure.
                LOG.warn("Failed to delete uncommitted Iceberg file {} for transaction {}: {}",
                        path, transactionId, e.getMessage());
            }
        }
    }

    @Override
    public void close() {
        IcebergStatementScope.TrackedTableLease lease;
        synchronized (beginLock) {
            closed = true;
            lease = tableLease;
            tableLease = null;
            beginLock.notifyAll();
        }
        if (lease != null) {
            lease.close();
        }
    }

    /** Package-visible accessors for the unit tests (and the T05 validation suite). */
    Transaction getTransaction() {
        return transaction;
    }

    Table getTable() {
        return table;
    }

    List<TIcebergCommitData> getCommitDataList() {
        return commitDataList;
    }

    /** The snapshot pinned at begin time for a DELETE/MERGE (null for INSERT/OVERWRITE); consumed by T05. */
    Long getBaseSnapshotId() {
        return baseSnapshotId;
    }

    // ─────────────────── REWRITE accessors (P6.4-T06; consumed by the rewrite coordinator + tests) ───────────────────

    IcebergWriteSchemaContext getRewriteSchemaContext() {
        Preconditions.checkState(rewriteSchemaContext != null, "Missing rewrite output schema context");
        return rewriteSchemaContext;
    }

    /** REWRITE OCC anchor captured at begin time (-1 when the table had no snapshot); the value passed to
     *  {@code RewriteFiles.validateFromSnapshot} at commit. */
    long getStartingSnapshotId() {
        return startingSnapshotId;
    }

    /** Number of original data files to remove (legacy {@code getFilesToDeleteCount}); available after
     *  {@link #updateRewriteFiles}. Feeds the {@code rewritten_data_files_count} result column. */
    int getFilesToDeleteCount() {
        synchronized (filesToDelete) {
            return filesToDelete.size();
        }
    }

    /** Number of new compacted data files added — populated DURING {@code commit()}
     *  ({@link #convertCommitDataToFilesToAdd}), so read it only after commit (legacy {@code getFilesToAddCount},
     *  which the executor reads after {@code finishRewrite}). Feeds the {@code added_data_files_count} column. */
    int getFilesToAddCount() {
        synchronized (filesToAdd) {
            return filesToAdd.size();
        }
    }

    /** Neutral SPI accessor for the rewrite driver: the post-commit added-data-files count (legacy
     *  {@code getFilesToAddCount}); the one rewrite-result statistic the engine cannot derive from its
     *  planning groups (the others come from {@code ConnectorRewriteGroup}). Read only after {@code commit()}. */
    @Override
    public int getRewriteAddedDataFilesCount() {
        return getFilesToAddCount();
    }

    /** Total byte size of the original data files to remove (legacy {@code getFilesToDeleteSize}). */
    long getFilesToDeleteSize() {
        synchronized (filesToDelete) {
            return filesToDelete.stream().mapToLong(DataFile::fileSizeInBytes).sum();
        }
    }

    /** Total byte size of the new compacted data files added (legacy {@code getFilesToAddSize}); post-commit. */
    long getFilesToAddSize() {
        synchronized (filesToAdd) {
            return filesToAdd.stream().mapToLong(DataFile::fileSizeInBytes).sum();
        }
    }
}
