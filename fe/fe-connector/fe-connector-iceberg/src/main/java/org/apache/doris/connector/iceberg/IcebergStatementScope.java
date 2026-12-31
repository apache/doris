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

import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.thrift.TIcebergDeleteFileDesc;

import com.google.common.base.Suppliers;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Connector-private helpers over the neutral {@link ConnectorStatementScope} (reached via
 * {@link ConnectorSession#getStatementScope()}), giving iceberg one place to key its per-statement state.
 *
 * <p>The scope is the per-statement table-load owner: read metadata and scan planning resolve one frozen
 * read table through {@link #sharedTable}; write shaping and
 * {@code beginWrite} use {@link #sharedWritableTable}. It also carries the merge-on-read rewritable-delete supply
 * from the scan seam to the write seam ({@link #rewritableDeleteSupply}), replacing the former per-catalog
 * singleton stash — the scope is per-statement, so a statement's supply is GC'd with it and a reused
 * prepared-statement scope is reset per execution (see {@code ExecuteCommand}).</p>
 *
 * <p>Under {@link ConnectorStatementScope#NONE} (offline planning / no live statement) {@link #sharedTable}
 * loads every time (byte-identical to the pre-scope behavior) and {@link #rewritableDeleteSupply} returns a
 * throwaway map that does NOT bridge scan→write — so a format-version&ge;3 row-level DML under NONE fails
 * loud at the write seam rather than silently resurrecting rows.</p>
 */
final class IcebergStatementScope {

    /**
     * Namespace for iceberg's per-statement RAW {@link Table} memo. Source-prefixed with the connector type
     * ("iceberg") so it stays distinct across a heterogeneous gateway; see {@link ConnectorStatementScopes}.
     */
    static final String TABLE_NAMESPACE = "iceberg.table";

    /** Separate namespace for mutable tables used by write planning and transaction creation. */
    static final String WRITABLE_TABLE_NAMESPACE = "iceberg.writable-table";

    /** Namespace for the HMS entry a view lookup classifies in an Iceberg HMS catalog. */
    static final String HMS_VIEW_RELATION_NAMESPACE = "iceberg.hms-view-relation";

    /**
     * Namespace for iceberg's per-statement rewritable-delete supply map (a per-statement singleton keyed by
     * catalog id + queryId, with no db/table — it aggregates across all touched data files). Source-prefixed
     * with the connector type ("iceberg").
     */
    static final String REWRITABLE_DELETE_SUPPLY_NAMESPACE = "iceberg.rewritable-delete-supply";
    static final String WRITE_SCHEMA_NAMESPACE = "iceberg.write-schema";
    static final String ACTIVE_WRITE_SCHEMA_NAMESPACE = "iceberg.active-write-schema";

    static final String MANIFEST_READER_NAMESPACE = "iceberg.manifest-reader";

    static final String MANIFEST_READ_BUDGET_NAMESPACE = "iceberg.manifest-read-budget";

    private IcebergStatementScope() {}

    /** One frozen table for the driver and its workers. Each worker owns a separate FileIO lease. */
    static final class RewriteRead {
        private final long catalogId;
        private final IcebergTableHandle handle;
        private final Object owner;
        private Supplier<IcebergWriteSchemaContext> writer;
        private final Supplier<ConnectorMvccPartitionView> partitionView;
        private final Supplier<List<ConnectorPartitionInfo>> partitions;

        private RewriteRead(ConnectorSession session, IcebergTableHandle handle, Object owner) {
            this.catalogId = session.getCatalogId();
            this.handle = handle;
            this.owner = owner;
            this.partitionView = Suppliers.memoize(
                    () -> IcebergPartitionUtils.buildMvccPartitionView(table(), handle.getSnapshotId()));
            this.partitions = Suppliers.memoize(
                    () -> IcebergPartitionUtils.listPartitions(table(), handle.getSnapshotId(), null, null));
        }

        ConnectorMvccPartitionView partitionView() {
            return partitionView.get();
        }

        List<ConnectorPartitionInfo> partitions() {
            return partitions.get();
        }

        Table table() {
            return readTable(owner);
        }

        // Worker statement scopes are independent, but all replacements use one writer and one manifest
        // conversion. In particular, parallel scans of mixed-format manifests may return different files first.
        private IcebergWriteSchemaContext sharedWriter(Supplier<IcebergWriteSchemaContext> loader) {
            synchronized (this) {
                if (writer == null) {
                    writer = Suppliers.memoize(loader::get);
                }
            }
            return writer.get();
        }

        private Object retain() {
            if (owner instanceof ScopedBorrow) {
                return new ScopedBorrow((ScopedBorrow) owner);
            }
            return owner instanceof TrackedTable ? ((TrackedTable) owner).retain() : owner;
        }
    }

    static RewriteRead rewriteRead(ConnectorSession session, IcebergTableHandle handle) {
        Object owner = ConnectorStatementScopes.getIfPresent(
                session, TABLE_NAMESPACE, handle.getDbName(), handle.getTableName());
        return owner == null ? null : new RewriteRead(session, handle, owner);
    }

    static RewriteRead workerRead(ConnectorSession session, String dbName, String tableName) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return null;
        }
        ConnectorTransaction tx = session.getCurrentTransaction().orElse(null);
        if (!(tx instanceof IcebergConnectorTransaction)) {
            return null;
        }
        RewriteRead read = ((IcebergConnectorTransaction) tx).getRewriteRead();
        return read != null && read.catalogId == session.getCatalogId()
                && read.handle.getDbName().equals(dbName) && read.handle.getTableName().equals(tableName)
                ? read : null;
    }

    private static Table readTable(Object owner) {
        if (owner instanceof ScopedBorrow) {
            return ((ScopedBorrow) owner).table;
        }
        return owner instanceof TrackedTable ? ((TrackedTable) owner).table() : (Table) owner;
    }

    private static Table resolveReadTable(ConnectorSession session, String dbName, String tableName,
            Supplier<Object> loader) {
        return readTable(ConnectorStatementScopes.resolveInStatement(session, TABLE_NAMESPACE, dbName, tableName,
                () -> {
                    RewriteRead shared = workerRead(session, dbName, tableName);
                    return shared == null ? loader.get() : shared.retain();
                }));
    }

    /** A frozen read or its live lease proves existence even if REFRESH retires the catalog cache. */
    static boolean hasReadTable(ConnectorSession session, String dbName, String tableName) {
        return ConnectorStatementScopes.getIfPresent(session, TABLE_NAMESPACE, dbName, tableName) != null
                || workerRead(session, dbName, tableName) != null;
    }

    /**
     * Loads and freezes the iceberg {@link Table} for {@code db.tbl} once per statement. The frozen operations
     * prevent another statement's write refresh from changing the metadata generation after slots are bound.
     */
    static Table sharedTable(ConnectorSession session, String dbName, String tableName, Supplier<Table> loader) {
        return resolveReadTable(session, dbName, tableName,
                () -> snapshotReadTable(loader.get(), dbName, tableName));
    }

    /**
     * Statement-scoped variant for a table borrowed from {@link IcebergTableCache}. The memoized holder is
     * {@link AutoCloseable}, so the engine's statement-scope teardown releases the borrower only after scan
     * pumps have quiesced. Cache eviction and statement completion may happen in either order; the underlying
     * FileIO is closed only after both owners release it.
     */
    static Table sharedBorrowedTable(ConnectorSession session, String dbName, String tableName,
            Supplier<IcebergTableCache.TableLease> loader, Supplier<Table> unscopedLoader) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            // NONE has no statement-end callback, so it cannot safely own a lease. Preserve its original direct
            // load-every-time behavior; creating a lease here would drop its only close handle and leak forever.
            return snapshotReadTable(unscopedLoader.get(), dbName, tableName);
        }
        return resolveReadTable(session, dbName, tableName, () -> new ScopedBorrow(loader.get()));
    }

    /** Shared across all Iceberg scans/catalogs in one execution, isolated across reused query scopes. */
    static Semaphore manifestReadBudget(ConnectorSession session, int concurrency) {
        if (session == null) {
            return new Semaphore(concurrency);
        }
        return session.getStatementScope().computeIfAbsent(
                MANIFEST_READ_BUDGET_NAMESPACE + ":" + session.getQueryId(), () -> new Semaphore(concurrency));
    }

    /** Shares active reads of the frozen table without retaining completed private manifest values. */
    static IcebergManifestReader manifestReader(ConnectorSession session, String dbName, String tableName,
            IcebergManifestCache cache, Table table, String queryId) {
        IcebergManifestReader present = ConnectorStatementScopes.getIfPresent(
                session, MANIFEST_READER_NAMESPACE, dbName, tableName);
        if (present != null) {
            return present;
        }
        // Retaining and inspecting the table can touch its FileIO. Keep both outside scope compute locks.
        AutoCloseable owner = readTableLeaseFactory(session, dbName, tableName).get();
        IcebergManifestReader candidate;
        try {
            candidate = new IcebergManifestReader(cache, table, queryId, owner);
        } catch (RuntimeException | Error failure) {
            try {
                owner.close();
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        try {
            IcebergManifestReader resolved = ConnectorStatementScopes.resolveInStatement(
                    session, MANIFEST_READER_NAMESPACE, dbName, tableName, () -> candidate);
            if (resolved != candidate) {
                candidate.close();
            }
            return resolved;
        } catch (RuntimeException | Error failure) {
            try {
                candidate.close();
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    /** Capture the existing statement owner; each actual callable retains it until its body exits. */
    static Supplier<AutoCloseable> readTableLeaseFactory(ConnectorSession session, String dbName, String tableName) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return () -> () -> { };
        }
        Object owner = ConnectorStatementScopes.resolveInStatement(session, TABLE_NAMESPACE, dbName, tableName,
                () -> {
                    throw new IllegalStateException("Read table was not resolved: " + dbName + "." + tableName);
                });
        if (owner instanceof TrackedTable) {
            return () -> ((TrackedTable) owner).retainLease()::close;
        }
        if (owner instanceof ScopedBorrow) {
            return () -> ((ScopedBorrow) owner).lease.retainLease()::close;
        }
        // A plain table is catalog-owned, with no statement-local FileIO cleanup.
        return () -> () -> { };
    }

    /** Runs a metadata-only load under a bounded lease when no statement scope exists. */
    static <T> T withBorrowedTable(ConnectorSession session, String dbName, String tableName,
            Supplier<IcebergTableCache.TableLease> loader, Supplier<Table> unscopedLoader,
            Function<Table, T> action) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            try (IcebergTableCache.TableLease lease = loader.get()) {
                return action.apply(lease.snapshotReadTable());
            }
        }
        return action.apply(sharedBorrowedTable(session, dbName, tableName, loader, unscopedLoader));
    }

    /** Statement-owned direct table for credential-dependent catalogs where cross-query caching is disabled. */
    static Table sharedTrackedTable(ConnectorSession session, String dbName, String tableName,
            IcebergCatalogResourceTracker resourceTracker, Supplier<Table> loader,
            Function<Table, Runnable> cleanupFactory) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            Table table = loader.get();
            try {
                return snapshotReadTable(table, dbName, tableName);
            } catch (RuntimeException | Error failure) {
                try {
                    cleanupFactory.apply(table).run();
                } catch (RuntimeException | Error cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
        }
        return resolveReadTable(session, dbName, tableName,
                () -> {
                    TrackedTable loaded = trackedTable(resourceTracker, loader, cleanupFactory, true);
                    try {
                        loaded.table = snapshotReadTable(loaded.table(), dbName, tableName);
                        return loaded;
                    } catch (RuntimeException | Error failure) {
                        try {
                            loaded.close();
                        } catch (RuntimeException | Error cleanupFailure) {
                            failure.addSuppressed(cleanupFailure);
                        }
                        throw failure;
                    }
                });
    }

    /** Runs a metadata-only direct load under a bounded generation owner outside a statement. */
    static <T> T withTrackedTable(ConnectorSession session, String dbName, String tableName,
            IcebergCatalogResourceTracker resourceTracker, Supplier<Table> loader,
            Function<Table, Runnable> cleanupFactory, Function<Table, T> action) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            try (TrackedTable tracked = trackedTable(resourceTracker, loader, cleanupFactory, false)) {
                return action.apply(snapshotReadTable(tracked.table(), dbName, tableName));
            }
        }
        return action.apply(sharedTrackedTable(
                session, dbName, tableName, resourceTracker, loader, cleanupFactory));
    }

    private static final class ScopedBorrow implements AutoCloseable {
        private final IcebergTableCache.TableLease lease;
        private final Table table;

        private ScopedBorrow(ScopedBorrow source) {
            this.lease = source.lease.retainLease();
            this.table = source.table;
        }

        private ScopedBorrow(IcebergTableCache.TableLease lease) {
            this.lease = lease;
            this.table = IcebergSnapshotTableOperations.v4ReadTable(lease.snapshotReadTable());
        }

        @Override
        public void close() {
            lease.close();
        }
    }

    /** Loads the mutable table used only by write planning and transaction creation. */
    static Table sharedWritableTable(
            ConnectorSession session, String dbName, String tableName, Supplier<Table> loader) {
        return ConnectorStatementScopes.resolveInStatement(
                session, WRITABLE_TABLE_NAMESPACE, dbName, tableName, loader);
    }

    /** Mutable table paired with the exact catalog generation that produced it. */
    static TrackedTable sharedTrackedWritableTable(ConnectorSession session, String dbName, String tableName,
            IcebergCatalogResourceTracker resourceTracker, Supplier<Table> loader,
            Function<Table, Runnable> cleanupFactory) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return trackedTable(resourceTracker, loader, cleanupFactory, false);
        }
        return ConnectorStatementScopes.resolveInStatement(
                session, WRITABLE_TABLE_NAMESPACE, dbName, tableName,
                () -> trackedTable(resourceTracker, loader, cleanupFactory, true));
    }

    private static TrackedTable trackedTable(IcebergCatalogResourceTracker resourceTracker,
            Supplier<Table> loader, Function<Table, Runnable> cleanupFactory, boolean statementOwned) {
        IcebergCatalogResourceTracker.TrackedResource<Table> tracked = resourceTracker.load(loader);
        try {
            return new TrackedTable(tracked, cleanupFactory.apply(tracked.resource()), statementOwned);
        } catch (RuntimeException | Error t) {
            tracked.close();
            throw t;
        }
    }

    static final class TrackedTable implements AutoCloseable {
        private final IcebergCatalogResourceTracker.TrackedResource<Table> tracked;
        private final Runnable tableCleanup;
        private final boolean statementOwned;
        private final AtomicInteger references = new AtomicInteger(1);
        // Read owners freeze this view before publication; writable owners retain the mutable table.
        private Table table;

        private TrackedTable(IcebergCatalogResourceTracker.TrackedResource<Table> tracked,
                Runnable tableCleanup, boolean statementOwned) {
            this.tracked = tracked;
            this.table = tracked.resource();
            this.tableCleanup = tableCleanup;
            this.statementOwned = statementOwned;
        }

        Table table() {
            return table;
        }

        TrackedTableLease retainLease() {
            return new TrackedTableLease(retain());
        }

        private TrackedTable retain() {
            int current = references.get();
            while (current != 0) {
                if (references.compareAndSet(current, current + 1)) {
                    return this;
                }
                current = references.get();
            }
            throw new IllegalStateException("Iceberg direct table owner is already closed");
        }

        boolean isStatementOwned() {
            return statementOwned;
        }

        @Override
        public void close() {
            release();
        }

        private void release() {
            int remaining = references.decrementAndGet();
            if (remaining == 0) {
                try {
                    tableCleanup.run();
                } finally {
                    tracked.close();
                }
            } else if (remaining < 0) {
                throw new IllegalStateException("Iceberg direct table owner released too many times");
            }
        }
    }

    static final class TrackedTableLease implements AutoCloseable {
        private final TrackedTable owner;
        private final AtomicBoolean closed = new AtomicBoolean();

        private TrackedTableLease(TrackedTable owner) {
            this.owner = owner;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                owner.release();
            }
        }
    }

    private static Table snapshotReadTable(Table table, String dbName, String tableName) {
        IcebergScanPlanning.rejectServerSideScanPlanning(table, dbName + "." + tableName);
        if (!(table instanceof BaseTable)) {
            return table;
        }
        BaseTable baseTable = (BaseTable) table;
        TableOperations operations = baseTable.operations();
        TableMetadata metadata = operations.current();
        // A shared manifest reader retains this table across scans. Bind V4 provenance here so later
        // consumers normalize legacy entries using the same resolver that prepared their manifests.
        return IcebergSnapshotTableOperations.v4ReadTable(new BaseTable(
                new IcebergSnapshotTableOperations(operations, metadata),
                table.name(), baseTable.reporter(), baseTable.labels()));
    }

    /**
     * Returns this statement's rewritable-delete supply map (RAW data-file path &rarr; its non-equality delete
     * descs), creating it empty on first use. The scan seam accumulates into it (per touched data file) and the
     * write seam drains it; keyed by catalog id + queryId so a cross-catalog MERGE keeps each table's supply
     * isolated. Under {@link ConnectorStatementScope#NONE} each call returns a fresh throwaway map, so scan and
     * write do NOT share — the write seam guards format-version&ge;3 DML against that (fail loud).
     */
    static Map<String, List<TIcebergDeleteFileDesc>> rewritableDeleteSupply(ConnectorSession session) {
        if (session == null) {
            // No session: a throwaway map that does NOT bridge scan->write (same as NONE).
            return new ConcurrentHashMap<>();
        }
        String key = REWRITABLE_DELETE_SUPPLY_NAMESPACE + ":" + session.getCatalogId() + ":" + session.getQueryId();
        return session.getStatementScope().computeIfAbsent(key, ConcurrentHashMap::new);
    }

    static IcebergWriteSchemaContext writeSchema(ConnectorSession session, String dbName,
            String tableName, Optional<String> branchName, Supplier<IcebergWriteSchemaContext> loader) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return loader.get();
        }
        String key = WRITE_SCHEMA_NAMESPACE + ":" + session.getCatalogId() + ":"
                + session.getQueryId() + ":" + dbName + ":" + tableName + ":"
                + branchName.orElse("");
        RewriteRead read = workerRead(session, dbName, tableName);
        IcebergWriteSchemaContext context = session.getStatementScope().computeIfAbsent(key,
                read == null ? loader : () -> read.sharedWriter(loader));
        activeWriteSchemas(session).put(tableKey(dbName, tableName), context);
        return context;
    }

    static Optional<IcebergWriteSchemaContext> activeWriteSchema(
            ConnectorSession session, String dbName, String tableName) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return Optional.empty();
        }
        return Optional.ofNullable(activeWriteSchemas(session).get(tableKey(dbName, tableName)));
    }

    private static Map<String, IcebergWriteSchemaContext> activeWriteSchemas(ConnectorSession session) {
        String key = ACTIVE_WRITE_SCHEMA_NAMESPACE + ":" + session.getCatalogId() + ":"
                + session.getQueryId();
        return session.getStatementScope().computeIfAbsent(key, ConcurrentHashMap::new);
    }

    private static String tableKey(String dbName, String tableName) {
        return dbName + "\u0000" + tableName;
    }
}
