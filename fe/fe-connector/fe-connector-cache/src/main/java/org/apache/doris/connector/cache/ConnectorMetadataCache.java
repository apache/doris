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

package org.apache.doris.connector.cache;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * GENERIC (engine-agnostic) cross-query cache of a connector's derived metadata, keyed by a table identity plus
 * an optional MVCC coordinate ({@link ConnectorTableKey}) and holding an opaque value {@code V}. It is the generic
 * form of the hand-rolled iceberg caches (e.g. {@code IcebergPartitionCache}): same construction pattern (a
 * contextual-only, manual-miss-load {@link MetaCache}), same {@link CacheSpec} wiring, same invalidation style
 * — but keyed by the engine-agnostic {@link ConnectorTableKey} and holding an opaque {@code V} instead of an
 * engine-specific value, so it has no engine-specific imports and is shared by every connector. Consumers today:
 * the hive/iceberg/paimon derived partition-view caches (entry {@code "partition_view"}); a connector may hold
 * several instances under distinct entry names.
 *
 * <p><b>Config</b>: {@code meta.cache.<engine>.<entry>.(enable|ttl-second|capacity)}, default ON / 86400s / 1000
 * entries (matching {@code IcebergPartitionCache}'s {@code DEFAULT_TABLE_CACHE_CAPACITY}). {@code enable=false} /
 * {@code ttl-second=0} / {@code capacity=0} each disable the cache (see {@link CacheSpec#isCacheEnabled}): {@link
 * #get} then calls the loader on every call, matching {@code IcebergPartitionCache}'s disabled-cache bypass.
 *
 * <p><b>Concurrency</b>: mirrors {@code IcebergPartitionCache} / {@code MaxComputePartitionCache} exactly — the
 * entry is contextual-only (no built-in loader; the caller supplies one per {@link #get} call) with manual miss
 * load, so a slow remote enumeration runs OUTSIDE Caffeine's compute lock (deduplicated per key by a striped lock)
 * on the calling thread, and its exception propagates to the caller unwrapped without poisoning the cache.
 */
public final class ConnectorMetadataCache<V> {

    /** Default TTL: 24h, matching the design doc's stated default and sibling caches' 24h TTL. */
    static final long DEFAULT_TTL_SECOND = 86400L;
    /** Default capacity, matching {@code IcebergPartitionCache}'s {@code DEFAULT_TABLE_CACHE_CAPACITY}. */
    static final long DEFAULT_CAPACITY = 1000L;

    private final CatalogMetaCache owner;
    private final MetaCache<ConnectorTableKey, V> entry;

    /**
     * @param engine    engine token for the {@code meta.cache.<engine>.<entry>.*} property namespace, e.g.
     *                  {@code "iceberg"}/{@code "paimon"}/{@code "hive"}/{@code "max_compute"}.
     * @param entryName the entry name within that namespace (e.g. {@code "partition_view"}); a connector may hold
     *                  several {@code ConnectorMetadataCache}s under distinct entry names.
     * @param props     the catalog properties; drives the {@link CacheSpec} (enable/ttl-second/capacity). May be
     *                  {@code null}, treated as empty (defaults apply).
     */
    public ConnectorMetadataCache(String engine, String entryName, Map<String, String> props) {
        this(CatalogMetaCache.unmanaged(), engine + "." + entryName, engine, entryName, props);
    }

    public ConnectorMetadataCache(
            CatalogMetaCache owner, String cacheName, String engine, String entryName, Map<String, String> props) {
        this(owner, cacheName, engine, entryName, props,
                key -> ScopePath.table(key.getDb(), key.getTable()));
    }

    public ConnectorMetadataCache(CatalogMetaCache owner, String cacheName, String engine, String entryName,
            Map<String, String> props, Function<ConnectorTableKey, ScopePath> scopeResolver) {
        this(owner, cacheName, engine, entryName, props, scopeResolver, MetaCacheSizeEstimators.reflective());
    }

    public ConnectorMetadataCache(CatalogMetaCache owner, String cacheName, String engine, String entryName,
            Map<String, String> props, Function<ConnectorTableKey, ScopePath> scopeResolver,
            MetaCacheSizeEstimator<ConnectorTableKey, V> sizeEstimator) {
        this.owner = Objects.requireNonNull(owner, "owner can not be null");
        Objects.requireNonNull(engine, "engine can not be null");
        Objects.requireNonNull(entryName, "entryName can not be null");
        Map<String, String> properties = props == null ? Collections.emptyMap() : props;
        CacheSpec spec = CacheSpec.fromProperties(properties, engine, entryName,
                CacheSpec.of(true, DEFAULT_TTL_SECOND, DEFAULT_CAPACITY));
        MetaCacheDefinition.Builder<ConnectorTableKey, V> builder = MetaCacheDefinition
                .<ConnectorTableKey, V>builder(cacheName, spec, scopeResolver)
                .budgetGroup(entryName);
        if (sizeEstimator != null) {
            builder.sizeEstimator(sizeEstimator);
        }
        this.entry = owner.create(builder.build());
    }

    /** Caching is on only when the resolved {@link CacheSpec} is effectively enabled (see {@link #entry}'s spec). */
    public boolean isEnabled() {
        return entry.isEnabled();
    }

    public boolean isWeightBounded() {
        return entry.isWeightBounded();
    }

    /**
     * Returns the cached value for {@code key} if present, else runs {@code loader}, caches and returns it.
     * Disabled cache -&gt; {@code loader} runs on every call. The loader runs OUTSIDE Caffeine's compute lock
     * (single-flight per key) and its exception propagates unwrapped; a failed load is never cached.
     */
    public V get(ConnectorTableKey key, Supplier<V> loader) {
        Objects.requireNonNull(loader, "loader can not be null");
        return entry.get(key, ignored -> loader.get());
    }

    /**
     * Like {@link #get(ConnectorTableKey, Supplier)}, for a value derived from another cached value (its source).
     * {@code isCurrent} tells whether a value was derived from the source the caller holds, which {@code loader}
     * derives it from; one that was not is dropped and loaded again. So a derived value follows its source and has
     * no freshness of its own: whatever its TTL, and however a reload or an invalidation of the source interleaves
     * with this call, the caller gets a value of its own source. Callers holding the same source share one load.
     */
    public V get(ConnectorTableKey key, Predicate<V> isCurrent, Supplier<V> loader) {
        Objects.requireNonNull(isCurrent, "isCurrent can not be null");
        V value = get(key, loader);
        if (isCurrent.test(value)) {
            return value;
        }
        entry.compareAndSet(key, value, null);
        V reloaded = get(key, loader);
        // Another caller, holding another source, can have loaded meanwhile: serve this one without caching.
        return isCurrent.test(reloaded) ? reloaded : loader.get();
    }

    /** Evicts every cached snapshot/schema entry of one (db, table). Backs REFRESH TABLE / table-level invalidation. */
    public void invalidateTable(String db, String table) {
        owner.invalidateTable(db, table);
    }

    /** Evicts every cached entry of one db (all its tables). Backs REFRESH DATABASE / db-level invalidation. */
    public void invalidateDb(String db) {
        owner.invalidateDatabase(db);
    }

    /** Evicts every cached entry. Backs REFRESH CATALOG. */
    public void invalidateAll() {
        owner.invalidateCatalog();
    }

    /** Test-only: current number of cached entries (accurate map membership, not Caffeine's estimate). */
    long size() {
        return entry.size();
    }
}
