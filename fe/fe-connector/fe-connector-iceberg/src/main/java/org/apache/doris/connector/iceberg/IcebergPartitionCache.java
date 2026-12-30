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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Per-catalog cache of an iceberg table's raw partition list (PERF-02), keyed by {@code (TableIdentifier,
 * snapshotId, schemaId, specId, metadataVersion)}. Restores the partition-info half of the legacy
 * {@code IcebergExternalMetaCache} that the SPI
 * cutover dropped: the analysis-phase PARTITIONS metadata-table scan
 * ({@link IcebergPartitionUtils#loadRawPartitionsUncached}, which the iceberg SDK materializes by reading EVERY
 * data+delete manifest of the snapshot) was re-run per query and re-run 4~6 times per MTMV refresh, with no
 * cross-query reuse. The three consumers ({@code buildMvccPartitionView} for the MVCC/MTMV partition view,
 * {@code listPartitions} for {@code selectedPartitionNum}, {@code listPartitionNames} for SHOW PARTITIONS) all
 * funnel through it, so they share a single scan per metadata generation.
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
 * {@code meta.cache.iceberg.table.ttl-second}; {@code 0} disables (read live), {@code -1} never expires.
 * Lives on the long-lived per-catalog {@link IcebergConnector}; a REFRESH CATALOG rebuilds the connector and
 * thus the cache.
 */
final class IcebergPartitionCache {

    // Two REST REFS responses for the same metadata file can resolve different histories if an origin
    // expires between their lazy ALL requests. Use the response identity without fetching that history:
    // an ALL request can replace the shared snapshot map even when validation subsequently fails.
    // Weak keys compare by identity and do not retain the metadata. A 304 reuses the same object and id.
    private static final Cache<TableMetadata, PartitionVersion> VERSIONS = Caffeine.newBuilder().weakKeys().build();
    private static final AtomicLong NEXT_REFS_ID = new AtomicLong();

    // Private copies share only scalars and the lazily computed digest. A value must never retain
    // the weak metadata key, its snapshots or decrypted file keys.
    static final class PartitionVersion {
        private final long refsId;
        private final boolean hasCurrent;
        private final long expired;
        private volatile String definition;

        private PartitionVersion(long refsId, boolean hasCurrent, long expired) {
            this.refsId = refsId;
            this.hasCurrent = hasCurrent;
            this.expired = expired;
        }

        private synchronized String definition(TableMetadata metadata) {
            if (definition == null) {
                definition = partitionDefinition(metadata, expired);
            }
            return definition;
        }

        void shareWith(TableMetadata copy) {
            VERSIONS.put(copy, this);
        }
    }

    static PartitionVersion partitionVersion(TableMetadata source) {
        // In v2+ an append increments both sequence and snapshot count. Expiry only reduces
        // the count. Capture it on the complete parent, never on a lazy private copy or REFS.
        return VERSIONS.get(source, metadata -> new PartitionVersion(0L, false,
                metadata.lastSequenceNumber() - metadata.snapshots().size()));
    }

    static void recordRestResponse(TableMetadata source, TableMetadata read, boolean refsOnly) {
        if (refsOnly) {
            VERSIONS.get(source, metadata -> new PartitionVersion(
                    NEXT_REFS_ID.incrementAndGet(), metadata.currentSnapshot() != null, 0L));
        }
        if (source != read) {
            partitionVersion(source).shareWith(read);
        }
    }

    static boolean hadCurrentSnapshot(TableMetadata metadata) {
        PartitionVersion version = VERSIONS.getIfPresent(metadata);
        return version != null && version.hasCurrent;
    }

    static long refsId(TableMetadata metadata) {
        PartitionVersion version = VERSIONS.getIfPresent(metadata);
        return version == null ? 0L : version.refsId;
    }

    static String cachedDefinitionForTest(TableMetadata metadata) {
        PartitionVersion version = VERSIONS.getIfPresent(metadata);
        return version == null ? null : version.definition;
    }

    static Optional<String> metadataVersion(Table table, long snapshotId, long schemaId) {
        return metadataVersion(table, snapshotId, schemaId, true);
    }

    static Optional<String> sqlCacheVersion(Table table, long snapshotId, long schemaId) {
        return metadataVersion(table, snapshotId, schemaId, false);
    }

    private static Optional<String> metadataVersion(Table table, long snapshotId, long schemaId,
            boolean partitionView) {
        // Custom catalog tables and unpublished metadata cannot supply a stable metadata generation.
        if (!(table instanceof BaseTable)) {
            return Optional.empty();
        }
        TableMetadata metadata = ((BaseTable) table).operations().current();
        String location = metadata.metadataFileLocation();
        if (location == null) {
            return Optional.empty();
        }
        String pin = metadata.uuid() + ":" + snapshotId + ":" + schemaId + ":";
        if (!partitionView) {
            return Optional.of(pin + location);
        }
        long responseId = refsId(metadata);
        if (responseId != 0L) {
            return Optional.of("refs:" + responseId + ":" + pin + location);
        }
        if (metadata.formatVersion() == 1 || metadata.uuid() == null) {
            return Optional.of(pin + location);
        }
        if (snapshotId < 0 && metadata.currentSnapshot() != null) {
            pin += metadata.currentSnapshot().snapshotId() + ":";
        }
        return Optional.of(pin + partitionVersion(metadata).definition(metadata));
    }

    private static String partitionDefinition(TableMetadata metadata, long expired) {
        Hasher hash = Hashing.sha256().newHasher().putLong(expired)
                .putInt(metadata.formatVersion()).putInt(metadata.defaultSpecId());
        // Cleanup permits schema and spec id reuse. The unified partition tuple uses every retained spec.
        hash.putString(SchemaParser.toJson(metadata.schema()), StandardCharsets.UTF_8);
        for (PartitionSpec spec : metadata.specs()) {
            hash.putString(PartitionSpecParser.toJson(spec), StandardCharsets.UTF_8);
        }
        return hash.hash().toString();
    }

    /** Immutable composite key for a partition projection at one metadata publication. */
    static final class Key {
        final TableIdentifier id;
        final long snapshotId;
        final int schemaId;
        final int specId;
        final String metadataVersion;

        Key(TableIdentifier id, long snapshotId, int schemaId, int specId) {
            this(id, snapshotId, schemaId, specId, null);
        }

        Key(TableIdentifier id, long snapshotId, int schemaId, int specId, String metadataVersion) {
            this.metadataVersion = metadataVersion;
            this.id = id;
            this.snapshotId = snapshotId;
            this.schemaId = schemaId;
            this.specId = specId;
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
                    && Objects.equals(metadataVersion, that.metadataVersion)
                    && Objects.equals(id, that.id);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, snapshotId, schemaId, specId, metadataVersion);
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
        this(owner, CacheSpec.of(true, ttlSeconds, maxSize));
    }

    IcebergPartitionCache(CatalogMetaCache owner, CacheSpec spec) {
        this.owner = owner;
        this.entry = owner.create(MetaCacheDefinition
                .<Key, CachedPartitions>builder("iceberg-partition", spec, IcebergPartitionCache::scope)
                .sizeEstimator(IcebergCacheSizeEstimator::estimatePartitionEntry)
                .build());
    }

    /** Caching is off only for ttl-second = 0 (or a disabled entry), meaning "always scan live". */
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
