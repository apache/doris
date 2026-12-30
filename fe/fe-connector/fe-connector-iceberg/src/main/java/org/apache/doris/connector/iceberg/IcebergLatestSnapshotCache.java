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
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheDefinition;
import org.apache.doris.connector.cache.ScopePath;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics;

import org.apache.iceberg.catalog.TableIdentifier;

import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Per-catalog cache of an iceberg table's LATEST snapshot, keyed by {@link TableIdentifier} (db.table).
 *
 * <p>Mirrors the paimon connector's {@code PaimonLatestSnapshotCache}: restores the legacy
 * {@code IcebergExternalMetaCache} table-cache semantics that the SPI cutover dropped.
 * Queries share the last complete snapshot until replacement, eviction or explicit invalidation. A due hit
 * starts a background reload with the catalog loader and still returns the current snapshot.
 *
 * <p><b>The pin keeps snapshot and schema IDs, statistics and the empty partition style together.</b>
 * {@code beginQuerySnapshot} pins the snapshot id <i>and</i> the LATEST schema id
 * ({@code table.schema().schemaId()} — not {@code currentSnapshot().schemaId()}, mirroring legacy
 * {@code IcebergUtils.getLatestIcebergSnapshot}). A schema-only {@code ALTER} bumps the latest schema id
 * without producing a new snapshot, so the ids must be captured atomically. When the snapshot id is negative,
 * the partition style must come from that same metadata generation; otherwise later spec evolution could make
 * an empty scan expose live partition metadata.
 *
 * <p>Backed by the shared {@link MetaCache} framework (independent-copy meta-cache migration): a
 * contextual, access-TTL entry whose per-query loader is supplied at {@link #getOrLoad}. The connector builds it
 * with the table entry's {@code meta.cache.iceberg.table.(enable|ttl-second|capacity)}: {@code enable=false},
 * {@code ttl-second = 0} or {@code capacity=0} disables caching (every read goes live, matching the legacy
 * "no-cache" catalog); otherwise the TTL is Caffeine {@code expireAfterAccess} with the capacity as its
 * {@code maxSize} (real LRU eviction, replacing the former clear-on-overflow). Manual miss-load is
 * on so the loader runs OUTSIDE Caffeine's compute lock (single-flight per key). Lives on the long-lived
 * per-catalog {@link IcebergConnector}; a REFRESH CATALOG rebuilds the connector and thus the cache.
 */
final class IcebergLatestSnapshotCache {

    /** Immutable atomic pin for the latest snapshot/schema and its resolved-empty partition style. */
    static final class CachedSnapshot {
        final long snapshotId;
        final UUID tableUuid;
        final long schemaId;
        final ConnectorSnapshotStatistics statistics;
        final ConnectorMvccPartitionView.Style emptyPartitionStyle;

        CachedSnapshot(long snapshotId, long schemaId) {
            this(snapshotId, schemaId, ConnectorMvccPartitionView.Style.UNPARTITIONED,
                    ConnectorSnapshotStatistics.EMPTY);
        }

        CachedSnapshot(long snapshotId, long schemaId,
                ConnectorMvccPartitionView.Style emptyPartitionStyle, ConnectorSnapshotStatistics statistics) {
            this(snapshotId, schemaId, emptyPartitionStyle, statistics, null);
        }

        CachedSnapshot(long snapshotId, long schemaId, ConnectorMvccPartitionView.Style emptyPartitionStyle,
                ConnectorSnapshotStatistics statistics, UUID tableUuid) {
            this.tableUuid = tableUuid;
            this.statistics = statistics;
            this.snapshotId = snapshotId;
            this.schemaId = schemaId;
            this.emptyPartitionStyle = emptyPartitionStyle;
        }
    }

    private final CatalogMetaCache owner;
    private final MetaCache<TableIdentifier, CachedSnapshot> entry;

    IcebergLatestSnapshotCache(long ttlSeconds, int maxSize) {
        this(CatalogMetaCache.unmanaged(), CacheSpec.of(true, ttlSeconds, maxSize));
    }

    IcebergLatestSnapshotCache(CatalogMetaCache owner, CacheSpec spec) {
        this(owner, spec, null);
    }

    /**
     * {@code refreshLoader}, when not null, reads a table's latest snapshot from its identifier alone, at catalog
     * level: a pin that is read again after FE's refresh interval is reloaded with it in the background.
     */
    IcebergLatestSnapshotCache(CatalogMetaCache owner, CacheSpec spec,
            Function<TableIdentifier, CachedSnapshot> refreshLoader) {
        this.owner = owner;
        MetaCacheDefinition.Builder<TableIdentifier, CachedSnapshot> definition = MetaCacheDefinition
                .<TableIdentifier, CachedSnapshot>builder(
                        "iceberg-latest-snapshot", spec, IcebergLatestSnapshotCache::scope)
                .sizeEstimator(IcebergCacheSizeEstimator::estimateLatestSnapshot);
        if (refreshLoader != null) {
            definition.loader(refreshLoader).autoRefresh();
        }
        this.entry = owner.create(definition.build());
    }

    /** Caching is on unless the spec disables it; a disabled cache means "always read live". */
    boolean isEnabled() {
        return entry.isEnabled();
    }

    /**
     * Returns the cached latest snapshot for {@code identifier} if present and unexpired, else runs
     * {@code loader} (the live {@code currentSnapshot()} + latest-schema read), caches and returns it. When
     * caching is disabled ({@link #isEnabled()} is false) {@code loader} runs every call and nothing is cached.
     * A hit refreshes the entry's expiry (access-based). The loader runs OUTSIDE Caffeine's compute lock
     * (single-flight per key); a disabled entry bypasses the cache entirely and always loads.
     */
    CachedSnapshot getOrLoad(TableIdentifier identifier, Supplier<CachedSnapshot> loader) {
        return entry.get(identifier, ignored -> loader.get());
    }

    /** Drops the cached entry for one table so the next read goes live (REFRESH TABLE). */
    void invalidate(TableIdentifier identifier) {
        owner.invalidateTable(identifier.namespace().toString(), identifier.name());
    }

    /**
     * Drops every cached entry for one database so the next read of any of its tables goes live
     * (REFRESH DATABASE / a Doris-issued DROP DATABASE). Entries are keyed by
     * {@code TableIdentifier.of(db, table)} (single-level namespace = {@code [db]}, see
     * {@code IcebergConnectorMetadata.beginQuerySnapshot}), so a db match is namespace equality.
     */
    void invalidateDb(String dbName) {
        owner.invalidateDatabase(dbName);
    }

    /** Drops all cached entries. */
    void invalidateAll() {
        owner.invalidateCatalog();
    }

    /** Test-only: current number of cached entries (accurate map membership, not Caffeine's estimate). */
    int size() {
        return Math.toIntExact(entry.size());
    }

    /** Test-only: the enable / TTL / capacity / weight spec this cache was built with. */
    CacheSpec cacheSpecForTest() {
        return entry.cacheSpec();
    }

    private static ScopePath scope(TableIdentifier identifier) {
        return ScopePath.table(identifier.namespace().toString(), identifier.name());
    }
}
