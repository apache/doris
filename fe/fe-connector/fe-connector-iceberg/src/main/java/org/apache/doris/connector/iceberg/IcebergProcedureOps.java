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

import org.apache.doris.connector.iceberg.action.BaseIcebergAction;
import org.apache.doris.connector.iceberg.action.IcebergExecuteActionFactory;
import org.apache.doris.connector.iceberg.action.IcebergRewriteDataFilesAction;
import org.apache.doris.connector.iceberg.rewrite.RewriteDataFilePlanner;
import org.apache.doris.connector.iceberg.rewrite.RewriteDataGroup;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureOps;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteStatistics;
import org.apache.doris.connector.spi.procedure.ProcedureExecutionMode;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.kerberos.HadoopAuthenticator;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;

import java.time.ZoneId;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Executes iceberg's {@code ALTER TABLE EXECUTE} procedures behind the {@link ConnectorProcedureOps} SPI.
 *
 * <p>Mirrors {@link IcebergWritePlanProvider}: a fresh instance per call over the lazily-built live
 * catalog, threading the same {@code properties} / {@link IcebergCatalogOps} / {@link ConnectorContext}
 * seams. The SDK table is loaded (inside {@code context.executeAuthenticated}) and the procedure body
 * runs in the connector; argument validation is connector-local (the engine cannot reach
 * {@code org.apache.doris.common.NamedArguments} across the import gate).</p>
 *
 * <p>{@link #getSupportedProcedures()} exports the factory's name list and
 * {@link #execute} routes through {@link IcebergExecuteActionFactory} → {@link BaseIcebergAction}: validate
 * arguments, load the SDK table inside {@code context.executeAuthenticated}, run the body and wrap the
 * single row. {@code rewrite_data_files} is planned as a distributed INSERT-SELECT operation and therefore
 * bypasses the single-call action factory.</p>
 */
public class IcebergProcedureOps implements ConnectorProcedureOps {

    // Catalog-level properties seam, retained for structural symmetry with IcebergWritePlanProvider. The
    // per-procedure arguments arrive through execute()'s own {@code properties} parameter (the EXECUTE
    // properties), so this field is not read here.
    private final Map<String, String> properties;
    // Per-request catalog-ops resolver: applied with the current ConnectorSession to obtain the IcebergCatalogOps
    // for that request. For a iceberg.rest.session=user catalog the connector passes this::newCatalogBackedOps so
    // ALTER TABLE ... EXECUTE loads the target table through the querying user's per-request delegated REST catalog
    // (fail-closed); every other catalog (and the offline-test ctor) resolves the single shared ops (s -> catalogOps).
    private final Function<ConnectorSession, IcebergCatalogOps> catalogOpsResolver;
    private final ConnectorContext context;
    private final IcebergCatalogResourceTracker resourceTracker;
    private final Function<Table, Runnable> tableCleanup;

    public IcebergProcedureOps(Map<String, String> properties, IcebergCatalogOps catalogOps,
            ConnectorContext context) {
        // Constant resolver: this ctor (offline tests + the pre-session connector path) binds a single ops that
        // ignores the session, so existing behaviour/tests are byte-identical.
        this(properties, session -> catalogOps, context);
    }

    /**
     * Session-aware ctor used by {@link IcebergConnector#getProcedureOps()}: {@code catalogOpsResolver} is applied
     * per request with the current {@link ConnectorSession} so a {@code iceberg.rest.session=user} catalog resolves
     * the querying user's per-request delegated catalog (the connector passes {@code this::newCatalogBackedOps});
     * every other catalog resolves the single shared ops.
     */
    public IcebergProcedureOps(Map<String, String> properties,
            Function<ConnectorSession, IcebergCatalogOps> catalogOpsResolver, ConnectorContext context) {
        this(properties, catalogOpsResolver, context, null, null);
    }

    IcebergProcedureOps(Map<String, String> properties,
            Function<ConnectorSession, IcebergCatalogOps> catalogOpsResolver, ConnectorContext context,
            IcebergCatalogResourceTracker resourceTracker, Function<Table, Runnable> tableCleanup) {
        this.properties = properties;
        this.catalogOpsResolver = catalogOpsResolver;
        this.context = context;
        this.resourceTracker = resourceTracker;
        this.tableCleanup = tableCleanup;
    }

    @Override
    public List<String> getSupportedProcedures() {
        return Arrays.asList(IcebergExecuteActionFactory.getSupportedActions());
    }

    /**
     * {@code rewrite_data_files} is the one distributed procedure — it runs N per-group INSERT-SELECT writes
     * under one shared transaction (the engine-side rewrite driver), so the engine must orchestrate it rather
     * than dispatch it through {@link #execute}. Every other iceberg procedure is a synchronous SDK call
     * ({@link ProcedureExecutionMode#SINGLE_CALL}). Case-insensitive to mirror the factory's
     * {@code actionType.toLowerCase()} dispatch.
     */
    @Override
    public ProcedureExecutionMode getExecutionMode(String procedureName) {
        return IcebergExecuteActionFactory.REWRITE_DATA_FILES.equalsIgnoreCase(procedureName)
                ? ProcedureExecutionMode.DISTRIBUTED
                : ProcedureExecutionMode.SINGLE_CALL;
    }

    @Override
    public ConnectorProcedureResult execute(ConnectorSession session, ConnectorTableHandle table,
            String procedureName, Map<String, String> properties,
            ConnectorPredicate whereCondition, List<String> partitionNames) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        // Build the procedure body (rejects unknown names) and validate its arguments before touching the
        // catalog — the engine has already performed the ALTER privilege check (D-062 §2).
        BaseIcebergAction action = IcebergExecuteActionFactory.createAction(
                procedureName, properties, partitionNames, whereCondition);
        action.validate();
        return runInAuthScope(handle, action, session);
    }

    @Override
    public Optional<ConnectorMvccSnapshot> prepareRewriteSnapshot(ConnectorSession session,
            ConnectorTableHandle table, ConnectorSession sourceSession) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        boolean delegated = sourceSession.getDelegatedCredential().isPresent();
        if (session.getCatalogId() != sourceSession.getCatalogId()
                || !Objects.equals(session.getUser(), sourceSession.getUser())
                || delegated != session.getDelegatedCredential().isPresent()
                || (delegated && !Objects.equals(session.getSessionId(), sourceSession.getSessionId()))) {
            throw new DorisConnectorException("Iceberg rewrite group must use the source session identity");
        }
        String dbName = handle.getDbName();
        String tableName = handle.getTableName();
        if (session != sourceSession && delegated) {
            // Revalidate the group's credential even when it borrows the prepared table.
            catalogOpsResolver.apply(session);
        }
        Supplier<ConnectorMvccSnapshot> pin = () -> {
            if (session.getStatementScope() == ConnectorStatementScope.NONE || resourceTracker == null) {
                if (session != sourceSession) {
                    throw new DorisConnectorException("Iceberg rewrite group requires a live statement scope");
                }
                return withCatalogLease(() -> catalogOpsResolver.apply(session)
                        .withTable(dbName, tableName, IcebergProcedureOps::rewriteSnapshot));
            }
            Table readTable = IcebergStatementScope.prepareRewriteTable(session, sourceSession, dbName, tableName,
                    resourceTracker, () -> catalogOpsResolver.apply(session).loadTable(dbName, tableName),
                    tableCleanup);
            return rewriteSnapshot(readTable);
        };
        try {
            return Optional.of(context == null ? pin.get() : context.executeAuthenticated(pin::get));
        } catch (DorisConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(
                    handle, e, "Failed to pin rewrite snapshot, error message is:");
        }
    }

    private static ConnectorMvccSnapshot rewriteSnapshot(Table table) {
        IcebergEncryptionRead.checkWrite(table);
        Snapshot current = table.currentSnapshot();
        ConnectorMvccPartitionView.Style emptyStyle = current == null
                && IcebergPartitionUtils.isValidRelatedTable(table)
                ? ConnectorMvccPartitionView.Style.RANGE : ConnectorMvccPartitionView.Style.UNPARTITIONED;
        return IcebergConnectorMetadata.retainedSnapshot(
                current == null ? -1L : current.snapshotId(), table.schema().schemaId(), emptyStyle);
    }

    /**
     * Plans {@code rewrite_data_files} (the one {@link ProcedureExecutionMode#DISTRIBUTED} iceberg procedure)
     * into bin-packed groups for the engine rewrite driver (WS-REWRITE R3). Builds the rewrite action directly
     * — the factory rejects {@code rewrite_data_files} for the single-call {@link #execute} path — validates its
     * arguments, then runs the connector {@link RewriteDataFilePlanner} (the SDK-only planning half) and returns
     * each group's data-file paths + stats in engine-neutral form.
     */
    @Override
    public List<ConnectorRewriteGroup> planRewrite(ConnectorSession session, ConnectorTableHandle table,
            String procedureName, Map<String, String> properties,
            ConnectorPredicate whereCondition, List<String> partitionNames) {
        if (!IcebergExecuteActionFactory.REWRITE_DATA_FILES.equalsIgnoreCase(procedureName)) {
            // Only rewrite_data_files is DISTRIBUTED for iceberg; fail loud on a miswired caller.
            throw new DorisConnectorException("Unsupported distributed iceberg procedure: " + procedureName);
        }
        IcebergTableHandle handle = (IcebergTableHandle) table;
        IcebergRewriteDataFilesAction action = new IcebergRewriteDataFilesAction(
                properties, partitionNames, whereCondition);
        action.validate();
        return planInAuthScope(handle, action, session);
    }

    /**
     * Renders the rewrite driver's statistics into {@code rewrite_data_files}' result row. Deliberately does
     * NOT enter an authorization scope and does not touch the catalog: it is pure local formatting, and the
     * engine also calls it on the "planned zero groups" path where no transaction exists.
     */
    @Override
    public ConnectorProcedureResult buildRewriteResult(String procedureName,
            ConnectorRewriteStatistics statistics) {
        if (!IcebergExecuteActionFactory.REWRITE_DATA_FILES.equalsIgnoreCase(procedureName)) {
            // Only rewrite_data_files is DISTRIBUTED for iceberg; fail loud on a miswired caller.
            throw new DorisConnectorException("Unsupported distributed iceberg procedure: " + procedureName);
        }
        return IcebergRewriteDataFilesAction.buildResult(statistics);
    }

    /**
     * Loads the table and runs the procedure body within ONE authenticated scope. The body's SDK
     * manipulation and remote {@code commit()} must run under the catalog's auth context (Kerberized
     * catalogs), mirroring the write path — recon §7 "commit 裹 executeAuthenticated"; this is the auth fix
     * the legacy fe-core actions lacked (the snapshot mutators ran their commit unauthenticated).
     *
     * <p>The body's own {@link DorisConnectorException} (argument / procedure-body failures) surfaces
     * verbatim — the engine command shell re-wraps it with the user-facing "Failed to execute action:"
     * prefix when {@code ExecuteActionCommand} is rewired to this SPI at the iceberg cutover (T07).
     *
     * <p>This method does NOT invalidate any cache. Cache invalidation is the engine's responsibility: after the
     * procedure returns, {@code ConnectorExecuteAction} refreshes the mutated table through the standard
     * refresh-table path — the only path that correctly drops BOTH the engine meta cache (keyed by the table's
     * LOCAL names) and the connector's own per-table cache (keyed by the REMOTE names), resolving both name
     * spaces from the engine's {@code ExternalTable}. The connector alone has only the REMOTE names and cannot
     * reach the engine meta cache correctly, so it must not drive invalidation. {@code session} carries the time
     * zone the {@code rollback_to_timestamp} body needs.
     */
    private ConnectorProcedureResult runInAuthScope(IcebergTableHandle handle, BaseIcebergAction action,
            ConnectorSession session) {
        return withCatalogLease(() -> runInAuthScopeUntracked(handle, action, session));
    }

    private ConnectorProcedureResult runInAuthScopeUntracked(IcebergTableHandle handle, BaseIcebergAction action,
            ConnectorSession session) {
        // Resolve the per-request ops before the auth scope so a session=user fail-closed surfaces the
        // DorisConnectorException verbatim (not wrapped by executeAuthenticated's catch).
        IcebergCatalogOps ops = catalogOpsResolver.apply(session);
        Function<Table, ConnectorProcedureResult> execute = table -> {
            // Some maintenance actions delete directly through FileIO without a transaction/CAS.
            // Apply the read-only encryption boundary before any action can open or stage objects.
            IcebergEncryptionRead.checkWrite(table);
            checkRestManifestWrite(table, action.getActionType());
            Table guarded = fenceProcedureFormat(wrapTableForProcedure(table));
            IcebergWriterHelper.validateWriteFormat(guarded);
            return action.execute(guarded, session);
        };
        ConnectorProcedureResult result;
        if (context == null) {
            result = ops.withTable(handle.getDbName(), handle.getTableName(), execute);
        } else {
            try {
                result = context.executeAuthenticated(() ->
                        ops.withTable(handle.getDbName(), handle.getTableName(), execute));
            } catch (DorisConnectorException e) {
                throw e;
            } catch (Exception e) {
                throw new DorisConnectorException("Failed to load iceberg table "
                        + handle.getDbName() + "." + handle.getTableName() + ": " + e.getMessage(), e);
            }
        }
        return result;
    }

    /**
     * Loads the table and plans the rewrite groups within ONE authenticated scope (manifest reads need the
     * catalog's auth context on Kerberized catalogs), mirroring {@link #runInAuthScope}. Unlike the procedure
     * bodies, planning does NOT mutate the table or invalidate caches — it only reads the current snapshot's
     * file scan tasks.
     */
    private List<ConnectorRewriteGroup> planInAuthScope(IcebergTableHandle handle,
            IcebergRewriteDataFilesAction action, ConnectorSession session) {
        return withCatalogLease(() -> planInAuthScopeUntracked(handle, action, session));
    }

    private List<ConnectorRewriteGroup> planInAuthScopeUntracked(IcebergTableHandle handle,
            IcebergRewriteDataFilesAction action, ConnectorSession session) {
        ZoneId sessionZone = IcebergTimeUtils.resolveSessionZone(session);
        RewriteDataFilePlanner planner = new RewriteDataFilePlanner(action.buildRewriteParameters(), sessionZone);
        // Resolve the per-request ops before the auth scope (see runInAuthScope): a session=user fail-closed
        // surfaces verbatim.
        IcebergCatalogOps ops = catalogOpsResolver.apply(session);
        Function<Table, List<RewriteDataGroup>> planTasks = table -> {
            IcebergEncryptionRead.checkWrite(table);
            checkRestManifestWrite(table, IcebergExecuteActionFactory.REWRITE_DATA_FILES);
            IcebergWriterHelper.validateWriteFormat(table);
            IcebergSchemaUtils.validateNoUnknownForWrite(table.schema());
            return planRewriteGroups(IcebergScanPlanning.requiresServerSideScanPlanning(table)
                    ? table : wrapTableForProcedure(table), handle, planner);
        };
        Table prepared = IcebergStatementScope.getRewriteTable(session, handle.getDbName(), handle.getTableName());
        Supplier<List<RewriteDataGroup>> plan = () -> prepared == null
                ? ops.withTable(handle.getDbName(), handle.getTableName(), planTasks) : planTasks.apply(prepared);
        List<RewriteDataGroup> groups;
        if (context == null) {
            groups = plan.get();
        } else {
            try {
                // A server-planned table (RESTTable) keeps its own newScan(), which asks the REST server for the
                // file scan tasks; rebuilding it as a plain BaseTable would plan from local manifests instead.
                groups = context.executeAuthenticated(plan::get);
            } catch (DorisConnectorException e) {
                throw e;
            } catch (Exception e) {
                throw new DorisConnectorException("Failed to plan rewrite for iceberg table "
                        + handle.getDbName() + "." + handle.getTableName() + ": " + e.getMessage(), e);
            }
        }
        return groups.stream().map(IcebergProcedureOps::toConnectorRewriteGroup).collect(Collectors.toList());
    }

    private void checkRestManifestWrite(Table table, String procedure) {
        if (Set.of(IcebergExecuteActionFactory.REWRITE_MANIFESTS,
                        IcebergExecuteActionFactory.REWRITE_DATA_FILES,
                        IcebergExecuteActionFactory.CHERRYPICK_SNAPSHOT,
                        IcebergExecuteActionFactory.PUBLISH_CHANGES).contains(procedure)) {
            // These maintenance actions can create plaintext manifests even without a native data sink.
            IcebergEncryptionRead.checkRestWrite(table, IcebergCatalogProperties.of(properties).getFlavor(), context);
        }
    }

    private List<RewriteDataGroup> planRewriteGroups(Table table, IcebergTableHandle handle,
            RewriteDataFilePlanner planner) {
        Long snapshotId = handle.isSnapshotResolved() ? Long.valueOf(handle.getSnapshotId()) : null;
        Schema schema = handle.getSchemaId() < 0 ? table.schema() : table.schemas().get((int) handle.getSchemaId());
        if (schema == null) {
            throw new DorisConnectorException("Rewrite read schema " + handle.getSchemaId()
                    + " is no longer available for iceberg table " + handle.getDbName() + "." + handle.getTableName());
        }
        return planner.planAndOrganizeTasks(table, snapshotId, schema);
    }

    /**
     * Routes the procedure table's {@code io()} through the plugin-side Kerberos {@code doAs} — the procedure-path
     * mirror of {@code IcebergScanPlanProvider.wrapTableForScan} and
     * {@code IcebergConnectorTransaction.openTransaction}. The {@code executeAuthenticated} scope around the body
     * covers only the calling thread, while iceberg reads and writes metadata files on its shared worker pool:
     * {@code expire_snapshots} reads the expired snapshots' manifest lists there after committing (CI:
     * test_iceberg_hadoop_catalog_kerberos failed "Failed to open input stream for file: .../snap-*.avro"),
     * {@code cherrypick_snapshot} writes the picked files' manifest there, and rewrite planning reads the manifests
     * of a multi-manifest table there. The wrapped FileIO keeps prefix listing for {@code remove_orphan_files}
     * ({@link IcebergAuthenticatedFileIO#withPrefixOperations}). Rewrite planning skips the wrap for a server-planned
     * table, whose scan tasks come from the REST server ({@link #planInAuthScopeUntracked}).
     *
     * <p>Non-Kerberos catalogs ({@code getPluginAuthenticator() == null}) and offline tests (plain context /
     * non-{@link BaseTable} fakes) get the table unchanged. Package-private for unit testing.
     */
    Table wrapTableForProcedure(Table table) {
        if (!(context instanceof TcclPinningConnectorContext) || !(table instanceof BaseTable)) {
            return table;
        }
        HadoopAuthenticator auth = ((TcclPinningConnectorContext) context).getPluginAuthenticator();
        if (auth == null) {
            return table;
        }
        BaseTable baseTable = (BaseTable) table;
        TableOperations rawOps = baseTable.operations();
        return new BaseTable(new IcebergAuthenticatedTableOperations(rawOps,
                IcebergAuthenticatedFileIO.withPrefixOperations(rawOps.io(), auth)),
                table.name(), baseTable.reporter(), baseTable.labels());
    }

    private Table fenceProcedureFormat(Table table) {
        if (!(table instanceof BaseTable)) {
            return table;
        }
        BaseTable base = (BaseTable) table;
        TableOperations ops = base.operations();
        return new BaseTable(new ProcedureTableOperations(ops, ops.current().formatVersion()),
                table.name(), base.reporter(), base.labels());
    }

    private static final class ProcedureTableOperations implements TableOperations {
        private final TableOperations delegate;
        private final int admittedFormat;
        private volatile boolean committed;

        private ProcedureTableOperations(TableOperations delegate, int admittedFormat) {
            this.delegate = delegate;
            this.admittedFormat = admittedFormat;
        }

        private TableMetadata validate(TableMetadata metadata) {
            Objects.requireNonNull(metadata, "Procedure table no longer exists");
            // A concurrent encryption change also revokes maintenance on refresh and CAS replay.
            IcebergEncryptionRead.checkWrite(metadata);
            if (metadata.formatVersion() != admittedFormat) {
                // A definite precommit refusal must be CleanableFailure so the SDK deletes staged metadata.
                throw new ValidationException("Iceberg table format changed during procedure: admitted %s, found %s",
                        admittedFormat, metadata.formatVersion());
            }
            return metadata;
        }

        @Override
        public TableMetadata current() {
            TableMetadata metadata = delegate.current();
            // SDK result events and expired-file cleanup read metadata after the mutation has succeeded.
            return committed ? metadata : validate(metadata);
        }

        @Override
        public TableMetadata refresh() {
            TableMetadata metadata = delegate.refresh();
            return committed ? metadata : validate(metadata);
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            // A previous successful mutation must not authorize another commit in a different format.
            committed = false;
            validate(base);
            validate(metadata);
            // The SDK refreshes before applying and after CAS conflicts, through this guard on every retry.
            IcebergRestSchemaCompatibility.commitWithFormatFence(delegate, base, metadata, admittedFormat);
            committed = true;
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
            return new ProcedureTableOperations(delegate.temp(validate(metadata)), admittedFormat);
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

    private <T> T withCatalogLease(Supplier<T> operation) {
        if (resourceTracker == null) {
            return operation.get();
        }
        try (IcebergCatalogResourceTracker.TrackedResource<T> tracked = resourceTracker.load(operation)) {
            return tracked.resource();
        }
    }

    /**
     * Converts a connector {@link RewriteDataGroup} to the engine-neutral {@link ConnectorRewriteGroup}: the
     * data files become their RAW iceberg paths ({@code dataFile.path()}) — the SAME key the scan provider
     * filters a per-group file scope by (WS-REWRITE R2 [INV-M1]); the counts/size are carried verbatim so the
     * engine sums them into the procedure's result row. {@code LinkedHashSet} keeps a stable iteration order.
     */
    private static ConnectorRewriteGroup toConnectorRewriteGroup(RewriteDataGroup group) {
        Set<String> dataFilePaths = group.getDataFiles().stream()
                .map(dataFile -> dataFile.path().toString())
                .collect(Collectors.toCollection(LinkedHashSet::new));
        return new ConnectorRewriteGroup(dataFilePaths, group.getDataFiles().size(),
                group.getTotalSize(), group.getDeleteFileCount());
    }
}
