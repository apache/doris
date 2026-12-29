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
import org.apache.doris.connector.cache.MetaCacheSizeEstimate;
import org.apache.doris.connector.cache.MetaCacheSizeEstimator;
import org.apache.doris.connector.cache.ScopePath;
import org.apache.doris.connector.iceberg.IcebergPartitionUtils.IcebergRawPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;

import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Per-catalog cache of an iceberg table's raw partition list (PERF-02), keyed by {@code (TableIdentifier,
 * snapshotId, schemaId, specId)}. Restores the partition-info half of the legacy
 * {@code IcebergExternalMetaCache} that the SPI
 * cutover dropped: the analysis-phase PARTITIONS metadata-table scan
 * ({@link IcebergPartitionUtils#loadRawPartitionsUncached}, which the iceberg SDK materializes by reading EVERY
 * data+delete manifest of the snapshot) was re-run per query and re-run 4~6 times per MTMV refresh, with no
 * cross-query reuse. The three consumers ({@code buildMvccPartitionView} for the MVCC/MTMV partition view,
 * {@code listPartitions} for {@code selectedPartitionNum}, {@code listPartitionNames} for SHOW PARTITIONS) all
 * funnel through it. Statistics-bearing RANGE reads use the full metadata identity, separate from
 * plain partition listing, so listing cannot populate a value that skips bounds.
 *
 * <p><b>Metadata-generation-keyed.</b> A data commit yields a new snapshot id, while schema/spec IDs fence
 * metadata-only evolution that changes Iceberg's unified partition struct without changing the snapshot.
 *
 * <p><b>No credential gate</b> (unlike {@link IcebergTableCache}): the cached value is pure metadata (partition
 * names, values, transforms, timestamps, snapshot ids) and carries no {@code FileIO} / credential, so it is
 * safe to share across users and is built unconditionally (only the TTL knob disables it).
 *
 * <p>Backed identically to {@link IcebergLatestSnapshotCache}: a contextual, access-TTL {@link MetaCache}
 * with manual miss-load, so the scan runs OUTSIDE Caffeine's compute lock and its exception (e.g. the
 * dropped-partition-source-column {@link org.apache.iceberg.exceptions.ValidationException} that
 * {@code listPartitions} degrades on) propagates verbatim and a failed scan is not cached. TTL is
 * {@code meta.cache.iceberg.table.ttl-second}; {@code <= 0} disables (read live). Lives on the long-lived
 * per-catalog {@link IcebergConnector}; a REFRESH CATALOG rebuilds the connector and thus the cache.
 */
final class IcebergPartitionCache {

    /** Immutable composite key: partition projection depends on the snapshot and current schema/spec metadata. */
    static final class Key {
        final TableIdentifier id;
        final long snapshotId;
        final long schemaId;
        final int specId;
        final String tableUuid;
        final String metadataLocation;

        Key(TableIdentifier id, long snapshotId, long schemaId, int specId) {
            this(id, snapshotId, schemaId, specId, null, null);
        }

        private Key(TableIdentifier id, long snapshotId, long schemaId, int specId,
                String tableUuid, String metadataLocation) {
            this.id = id;
            this.snapshotId = snapshotId;
            this.schemaId = schemaId;
            this.specId = specId;
            this.tableUuid = tableUuid;
            this.metadataLocation = metadataLocation;
        }

        static Key forRange(Table table, TableIdentifier id, long snapshotId, long schemaId) {
            if (!(table instanceof HasTableOperations)) {
                return null;
            }
            TableMetadata metadata = ((HasTableOperations) table).operations().current();
            if (metadata.uuid() == null || metadata.metadataFileLocation() == null) {
                return null;
            }
            return new Key(id, snapshotId, schemaId, metadata.defaultSpecId(),
                    metadata.uuid(), metadata.metadataFileLocation());
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Key)) {
                return false;
            }
            Key that = (Key) o;
            return snapshotId == that.snapshotId
                    && schemaId == that.schemaId
                    && specId == that.specId
                    && Objects.equals(id, that.id)
                    && Objects.equals(tableUuid, that.tableUuid)
                    && Objects.equals(metadataLocation, that.metadataLocation);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, snapshotId, schemaId, specId, tableUuid, metadataLocation);
        }
    }

    /** Derived RANGE views share the same exact metadata identity as their raw statistics. */
    static final class RangeViews {
        private final CatalogMetaCache owner;
        private final MetaCache<Key, ConnectorMvccPartitionView> entry;

        RangeViews(CatalogMetaCache owner, Map<String, String> properties) {
            this.owner = owner;
            CacheSpec spec = CacheSpec.fromProperties(properties, "iceberg", "partition_view",
                    CacheSpec.of(true, 86400L, 1000L));
            this.entry = owner.create(MetaCacheDefinition
                    .<Key, ConnectorMvccPartitionView>builder("iceberg.mvcc-partition-view", spec,
                            IcebergPartitionCache::scope)
                    .budgetGroup("partition_view")
                    .sizeEstimator(IcebergCacheSizeEstimator::estimateMvccPartitionViewEntry)
                    .build());
        }

        ConnectorMvccPartitionView get(Key key, Supplier<ConnectorMvccPartitionView> loader) {
            return entry.get(key, ignored -> loader.get());
        }

        void invalidateTable(String db, String table) {
            owner.invalidateTable(db, table);
        }
    }

    static final class CachedPartitions {
        final List<IcebergRawPartition> partitions;
        final MetaCacheSizeEstimate sizeEstimate;

        CachedPartitions(List<IcebergRawPartition> partitions, boolean estimateWeight) {
            this.partitions = estimateWeight
                    ? Collections.unmodifiableList(new ArrayList<>(partitions))
                    : partitions;
            this.sizeEstimate = estimateWeight
                    ? MetaCacheSizeEstimator.estimateSafely("iceberg_partition_estimator_failure",
                            () -> MetaCacheSizeEstimate.complete(
                                    IcebergCacheSizeEstimator.estimatePartitions(this.partitions)))
                    : MetaCacheSizeEstimate.complete(0L);
        }
    }

    private final CatalogMetaCache owner;
    private final MetaCache<Key, CachedPartitions> entry;

    IcebergPartitionCache(long ttlSeconds, int maxSize) {
        this(CatalogMetaCache.unmanaged(), ttlSeconds, maxSize);
    }

    IcebergPartitionCache(CatalogMetaCache owner, long ttlSeconds, int maxSize) {
        this(owner, CacheSpec.ofConnectorTtl(ttlSeconds, maxSize));
    }

    IcebergPartitionCache(CatalogMetaCache owner, CacheSpec spec) {
        this.owner = owner;
        this.entry = owner.create(MetaCacheDefinition
                .<Key, CachedPartitions>builder("iceberg-partition", spec, IcebergPartitionCache::scope)
                .sizeEstimator(IcebergCacheSizeEstimator::estimatePartitionEntry)
                .build());
    }

    /** Caching is on only when the TTL is positive; ttl-second &lt;= 0 means "always scan live". */
    boolean isEnabled() {
        return entry.isEnabled();
    }

    /**
     * Returns the cached raw partition list for {@code key} if present and unexpired, else runs {@code loader}
     * (the live PARTITIONS scan), caches and returns it. Disabled cache -&gt; {@code loader} every call. The
     * loader runs OUTSIDE Caffeine's compute lock (single-flight per key) and its exception propagates unwrapped.
     */
    List<IcebergRawPartition> getOrLoad(Key key, Supplier<List<IcebergRawPartition>> loader) {
        return entry.get(key, ignored -> new CachedPartitions(loader.get(),
                entry.isEnabled() && entry.isWeightBounded())).partitions;
    }

    /** Drops every cached snapshot entry for one table so the next read scans live (REFRESH TABLE). */
    void invalidate(TableIdentifier id) {
        owner.invalidateTable(id.namespace().toString(), id.name());
    }

    /** Drops every cached entry for one database (REFRESH DATABASE / DROP DATABASE); db match = namespace equality. */
    void invalidateDb(String dbName) {
        owner.invalidateDatabase(dbName);
    }

    /** Drops all cached entries (REFRESH CATALOG). */
    void invalidateAll() {
        owner.invalidateCatalog();
    }

    /** Test-only: current number of cached entries (accurate map membership, not Caffeine's estimate). */
    int size() {
        return Math.toIntExact(entry.size());
    }

    /** Test-only: how many times the live loader (the PARTITIONS scan) actually ran — the metric gate. */
    long loadCountForTest() {
        return entry.loadSuccessCount();
    }

    private static ScopePath scope(Key key) {
        return ScopePath.table(key.id.namespace().toString(), key.id.name());
    }
}
