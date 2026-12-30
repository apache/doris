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

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.JvmSizeUtils;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheCleanup;
import org.apache.doris.connector.cache.MetaCacheDefinition;
import org.apache.doris.connector.cache.MetaCacheSizeEstimate;
import org.apache.doris.connector.cache.MetaCacheSizeEstimator;
import org.apache.doris.connector.cache.ScopePath;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Per-catalog cache of the RAW iceberg {@link Table} object, keyed by {@link TableIdentifier} (db.table)
 * (PERF-01). This restores the OTHER half of the legacy {@code IcebergExternalMetaCache} that the SPI cutover
 * dropped: {@link IcebergLatestSnapshotCache} kept only the {@code (snapshotId, schemaId)} pin, so every SPI
 * read entry ({@code getColumnHandles}, {@code getTableStatistics}, the scan provider's {@code resolveTable},
 * ...) re-loaded the table from the remote catalog (a metastore RPC + a {@code metadata.json} read). This cache
 * lets consecutive queries — and the analysis/planning phases of one query, whose handles have distinct memo
 * lineages — reuse a single loaded table, exactly as the legacy with-cache catalog did.
 *
 * <p><b>Backing.</b> Reuses the shared {@link MetaCache} framework identically to
 * {@link IcebergLatestSnapshotCache}: a contextual, access-TTL entry whose per-key loader is supplied at
 * {@link #getOrLoad}, with manual miss-load on so the loader runs OUTSIDE Caffeine's compute lock
 * (single-flight per key) and propagates its exception verbatim (a concurrent-drop
 * {@code NoSuchTableException} reaches the caller unwrapped, preserving each read entry's own degradation).
 * TTL is {@code meta.cache.iceberg.table.ttl-second} — the same knob that governs the snapshot cache: a
 * value {@code 0} disables caching (every read goes live), {@code -1} keeps a table without expiry or refresh,
 * a positive value is Caffeine {@code expireAfterAccess} with a {@code maxSize} capacity, and a table read again
 * after FE's refresh interval is reloaded in the background. Lives on the long-lived per-catalog
 * {@link IcebergConnector}; a REFRESH CATALOG rebuilds the connector and thus the cache.
 *
 * <p><b>Values own RAW tables.</b> The scan provider applies {@code wrapTableForScan} (the Kerberos
 * {@code doAs} FileIO wrap) per call on the way out, so no per-request authenticator is ever frozen into a
 * shared entry. A weight-bounded owner also retains and accounts for one serialized metadata generation;
 * each statement parses that generation into a private read table so Iceberg's lazy manifest fields cannot
 * grow the already-admitted cache value.
 *
 * <p><b>Credential isolation.</b> A raw table carries its FileIO's credentials, so this cross-query layer is
 * built ONLY when the connector's credentials are query-independent — it is left disabled (the connector
 * passes {@code null}) for {@code iceberg.rest.session=user} (per-user delegated FileIO) and REST
 * vended-credentials (server-vended tokens expire within the query, and iceberg keeps them fresh by reloading
 * the table each query). See {@code IcebergConnector}.
 */
final class IcebergTableCache {

    private final CatalogMetaCache owner;
    private final MetaCache<TableIdentifier, TableOwner> entry;
    private final Function<Table, Runnable> cleanupFactory;
    private final IcebergCatalogResourceTracker resourceTracker;
    private final AtomicBoolean closed = new AtomicBoolean();

    IcebergTableCache(long ttlSeconds, int maxSize) {
        this(CatalogMetaCache.unmanaged(), ttlSeconds, maxSize, table -> () -> { }, null);
    }

    IcebergTableCache(long ttlSeconds, int maxSize, Function<Table, Runnable> cleanupFactory) {
        this(CatalogMetaCache.unmanaged(), ttlSeconds, maxSize, cleanupFactory, null);
    }

    IcebergTableCache(long ttlSeconds, int maxSize, Function<Table, Runnable> cleanupFactory,
            IcebergCatalogResourceTracker resourceTracker) {
        this(CatalogMetaCache.unmanaged(), ttlSeconds, maxSize, cleanupFactory, resourceTracker);
    }

    IcebergTableCache(CatalogMetaCache owner, long ttlSeconds, int maxSize,
            Function<Table, Runnable> cleanupFactory, IcebergCatalogResourceTracker resourceTracker) {
        this(owner, CacheSpec.of(true, ttlSeconds, maxSize), cleanupFactory, resourceTracker);
    }

    IcebergTableCache(CatalogMetaCache owner, CacheSpec spec,
            Function<Table, Runnable> cleanupFactory, IcebergCatalogResourceTracker resourceTracker) {
        this(owner, spec, cleanupFactory, resourceTracker, null);
    }

    /**
     * {@code refreshLoader}, when not null, loads a table from its identifier alone, at catalog level: a cached
     * table that is read again after FE's refresh interval is replaced in the background by a new owner built from
     * it, and the replaced owner is released.
     */
    IcebergTableCache(CatalogMetaCache owner, CacheSpec spec, Function<Table, Runnable> cleanupFactory,
            IcebergCatalogResourceTracker resourceTracker, Function<TableIdentifier, Table> refreshLoader) {
        this.owner = owner;
        this.cleanupFactory = cleanupFactory;
        this.resourceTracker = resourceTracker;
        MetaCacheDefinition.Builder<TableIdentifier, TableOwner> definition = MetaCacheDefinition
                .<TableIdentifier, TableOwner>builder("iceberg-table", spec, IcebergTableCache::scope)
                .removalListener((identifier, tableOwner, reason) -> tableOwner.release())
                .discardListener((identifier, tableOwner) -> tableOwner.release())
                .retainIf(tableOwner -> tableOwner.cacheable)
                .sizeEstimator(IcebergCacheSizeEstimator::estimateTableEntry);
        if (refreshLoader != null) {
            // A refreshed owner has no borrower: it starts with the cache reference only.
            definition.loader(identifier -> loadOwner(identifier, () -> refreshLoader.apply(identifier), false))
                    .autoRefresh();
        }
        this.entry = owner.create(definition.build());
    }

    /** Caching is off only for ttl-second = 0 (or a disabled entry), meaning "always read live". */
    boolean isEnabled() {
        return entry.isEnabled();
    }

    /** Only a retained, unexpired table proves existence; never loads or caches a boolean answer. */
    boolean contains(TableIdentifier identifier) {
        return entry.getIfPresent(identifier) != null;
    }

    /**
     * Returns the cached table for {@code identifier} if present and unexpired, else runs {@code loader} (the
     * live remote {@code loadTable}), caches and returns it. When caching is disabled ({@link #isEnabled()} is
     * false) {@code loader} runs every call and nothing is cached. A hit refreshes the entry's expiry
     * (access-based). Concurrent misses use isolated load scopes until the loaded table can be classified;
     * only completed plaintext tables are shared. Loaders run outside Caffeine's lock and failures propagate
     * unwrapped.
     */
    TableLease borrow(TableIdentifier identifier, Supplier<Table> loader) {
        while (true) {
            if (closed.get()) {
                throw new IllegalStateException("Iceberg table cache is already closed");
            }
            TableOwner[] loadedHere = {null};
            // A declined encrypted load still carries a live SDK manager. Keep that in-flight value
            // private to this borrow too, so concurrent statements cannot reuse its unwrapped keys.
            TableOwner owner = entry.getForLoadScope(identifier, loadedHere, ignored -> {
                TableOwner loaded = loadOwner(identifier, loader, true);
                loadedHere[0] = loaded;
                return loaded;
            });
            try {
                if (closed.get()) {
                    // close() may have invalidated the cache while this loader was outside the cache lock.
                    // Remove a late publication before releasing the loader reference below.
                    entry.invalidateKey(identifier);
                    throw new IllegalStateException("Iceberg table cache is already closed");
                }
                TableLease lease = owner.tryBorrow();
                if (lease != null) {
                    if (owner.refsMetadata == null || owner.refsMetadata.currentSnapshot() != null) {
                        return lease;
                    }
                    // Iceberg can replace the snapshot index before a lazy ALL load rejects a
                    // missing current version. Discard this owner and reload from the catalog.
                    try (lease) {
                        invalidateIfCurrent(identifier, lease);
                    }
                    if (loadedHere[0] != null) {
                        throw new IllegalStateException("REST response lost its current snapshot for " + identifier);
                    }
                }
                // Removal won the race between lookup and retain. Retry against the current cache generation.
            } finally {
                if (loadedHere[0] != null) {
                    loadedHere[0].release();
                }
            }
        }
    }

    /**
     * Loads one table into a new owner, holding the catalog's resource generation across the load. A borrower's
     * owner also carries the temporary loader reference that bridges publication to its first borrow; a refreshed
     * owner carries the cache reference only.
     */
    private TableOwner loadOwner(TableIdentifier identifier, Supplier<Table> loader, boolean forBorrower) {
        IcebergCatalogResourceTracker.LoadGuard guard = resourceTracker == null ? null : resourceTracker.beginLoad();
        try {
            Table table = loader.get();
            Runnable tableCleanup = cleanupFactory.apply(table);
            IcebergCatalogResourceTracker.ResourceLease catalogLease = guard == null ? null : guard.promote();
            Runnable cleanup = () -> {
                try {
                    tableCleanup.run();
                } finally {
                    if (catalogLease != null) {
                        catalogLease.close();
                    }
                }
            };
            try {
                // Reject before weight estimation/metadata serialization as well as snapshot conversion.
                IcebergScanPlanning.rejectServerSideScanPlanning(table, identifier.toString());
                return new TableOwner(table, cleanup, forBorrower, entry.isEnabled() && entry.isWeightBounded());
            } catch (RuntimeException | Error failure) {
                try {
                    cleanup.run();
                } catch (RuntimeException | Error cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
        } finally {
            if (guard != null) {
                guard.close();
            }
        }
    }

    /** Test-only convenience for cache membership tests that do not model a live statement borrower. */
    Table getOrLoad(TableIdentifier identifier, Supplier<Table> loader) {
        try (TableLease lease = borrow(identifier, loader)) {
            return lease.table();
        }
    }

    void invalidateIfCurrent(TableIdentifier identifier, TableLease rejected) {
        // Another borrower may already have retired the bad owner and published its replacement.
        entry.observe(identifier, rejected.owner).ifPresent(observation -> observation.invalidateIfCurrent(() -> true));
    }

    /** Drops the cached entry for one table so the next read goes live (REFRESH TABLE). */
    void invalidate(TableIdentifier identifier) {
        owner.invalidateTable(identifier.namespace().toString(), identifier.name());
    }

    /**
     * Drops every cached entry for one database so the next read of any of its tables goes live
     * (REFRESH DATABASE / a Doris-issued DROP DATABASE). Entries are keyed by
     * {@code TableIdentifier.of(db, table)} (single-level namespace = {@code [db]}), so a db match is
     * namespace equality — mirroring {@link IcebergLatestSnapshotCache#invalidateDb}.
     */
    void invalidateDb(String dbName) {
        owner.invalidateDatabase(dbName);
    }

    /** Drops all cached entries. */
    void invalidateAll() {
        owner.invalidateCatalog();
    }

    /** Seals new borrows and retires every cache owner, including loaders that publish after invalidation. */
    void close() {
        if (closed.compareAndSet(false, true)) {
            // FE may already have retired the owner before scheduling connector.close(). Remove this exact
            // registration, which is idempotent after owner.close(), rather than invalidating a closed owner.
            owner.remove(entry);
        }
    }

    /** Test-only: current number of cached entries (accurate map membership, not Caffeine's estimate). */
    int size() {
        return Math.toIntExact(entry.size());
    }

    private static ScopePath scope(TableIdentifier identifier) {
        return ScopePath.table(identifier.namespace().toString(), identifier.name());
    }

    static final class TableLease implements AutoCloseable {
        private final TableOwner owner;
        private final AtomicBoolean closed = new AtomicBoolean();

        private TableLease(TableOwner owner) {
            this.owner = owner;
        }

        Table table() {
            return owner.table;
        }

        Table snapshotReadTable() {
            return owner.snapshotReadTable();
        }

        TableLease retainLease() {
            TableLease retained = owner.tryBorrow();
            if (retained == null) {
                throw new IllegalStateException("Iceberg table owner is already closed");
            }
            return retained;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                owner.release();
            }
        }
    }

    static final class TableOwner {
        private final Table table;
        private final Runnable cleanup;
        private final String snapshotMetadataJson;
        private final String snapshotMetadataLocation;
        private final IcebergPartitionCache.PartitionVersion snapshotVersion;
        private final TableMetadata refsMetadata;
        final MetaCacheSizeEstimate sizeEstimate;
        private final boolean cacheable;
        // A newly loaded value starts with a cache reference and a temporary loader reference. The temporary
        // reference bridges publication/discard to the first borrow, including invalidation-before-publication.
        private final AtomicInteger references;

        private TableOwner(Table table, Runnable cleanup, boolean loading, boolean estimateWeight) {
            this.table = table;
            this.cleanup = cleanup;
            // SDK managers cache unwrapped keys. Even an unweighted cache must release this table
            // with its statement, so a later statement performs its own catalog/KMS authorization.
            this.cacheable = !IcebergEncryptionRead.isEncrypted(table);
            TableMetadata published = table instanceof BaseTable ? ((BaseTable) table).operations().current() : null;
            this.refsMetadata = published != null && IcebergPartitionCache.hadCurrentSnapshot(published)
                    ? published : null;
            String[] metadataJson = {null};
            String[] metadataLocation = {null};
            IcebergPartitionCache.PartitionVersion[] version = {null};
            this.sizeEstimate = estimateWeight && cacheable
                    ? MetaCacheSizeEstimator.estimateSafely("iceberg_table_estimator_failure",
                            () -> {
                                if (!IcebergCacheSizeEstimator.areSnapshotsLoaded(table)) {
                                    // Serializing or weighing a lazily supplied snapshot list would fetch every
                                    // snapshot remotely on each miss. Decline retention; borrowers keep reading
                                    // the live table, whose supplier still serves historical snapshots.
                                    return MetaCacheSizeEstimate.incomplete("iceberg_snapshots_not_loaded");
                                }
                                long serializedMetadataBytes = 0L;
                                if (table instanceof BaseTable) {
                                    TableMetadata metadata = ((BaseTable) table).operations().current();
                                    String json = TableMetadataParser.toJson(metadata);
                                    metadataJson[0] = json;
                                    metadataLocation[0] = metadata.metadataFileLocation();
                                    version[0] = IcebergPartitionCache.partitionVersion(metadata);
                                    serializedMetadataBytes =
                                            IcebergCacheSizeEstimator.estimateSerializedTableMetadata(json);
                                }
                                // Iceberg v1 serialization materializes lazy embedded-manifest state on the
                                // retained BaseSnapshot, so weigh the table only after serialization completes.
                                long bytes = JvmSizeUtils.saturatedAdd(
                                        IcebergCacheSizeEstimator.estimateTable(table), serializedMetadataBytes);
                                return MetaCacheSizeEstimate.complete(bytes);
                            })
                    : MetaCacheSizeEstimate.complete(0L);
            // Serialization materializes v1 manifests with dummy InputFiles. Even an uncached borrower
            // needs the successful JSON to reconstruct snapshots that can resolve manifests with real IO.
            this.snapshotMetadataJson = metadataJson[0];
            this.snapshotMetadataLocation = metadataLocation[0];
            this.snapshotVersion = version[0];
            this.references = new AtomicInteger(loading ? 2 : 1);
        }

        private Table snapshotReadTable() {
            if (!(table instanceof BaseTable)) {
                return table;
            }
            BaseTable baseTable = (BaseTable) table;
            TableOperations operations = baseTable.operations();
            TableMetadata metadata;
            if (snapshotMetadataJson == null) {
                metadata = operations.current();
            } else {
                // A weighted cache reconstructs a private copy of the same, already resolved response.
                metadata = TableMetadataParser.fromJson(snapshotMetadataLocation, snapshotMetadataJson);
                snapshotVersion.shareWith(metadata);
            }
            return new BaseTable(new IcebergSnapshotTableOperations(operations, metadata),
                    table.name(), baseTable.reporter(), baseTable.labels());
        }

        private TableLease tryBorrow() {
            int current = references.get();
            while (current != 0) {
                if (references.compareAndSet(current, current + 1)) {
                    return new TableLease(this);
                }
                current = references.get();
            }
            return null;
        }

        private void release() {
            int remaining = references.decrementAndGet();
            if (remaining == 0) {
                // Drop cache/borrower ownership synchronously; physical FileIO close belongs to the host reclaimer.
                // Keep the plugin's loader alive through the close, even when replay uses the FE context loader.
                MetaCacheCleanup.reclaimResource("Iceberg table " + table.name(), () -> {
                    Thread thread = Thread.currentThread();
                    ClassLoader previous = thread.getContextClassLoader();
                    try {
                        thread.setContextClassLoader(IcebergTableCache.class.getClassLoader());
                        cleanup.run();
                    } finally {
                        thread.setContextClassLoader(previous);
                    }
                });
            } else if (remaining < 0) {
                throw new IllegalStateException("Iceberg table owner released too many times: " + table.name());
            }
        }
    }
}
