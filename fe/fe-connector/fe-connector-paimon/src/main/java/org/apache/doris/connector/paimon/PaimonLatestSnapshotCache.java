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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheDefinition;
import org.apache.doris.connector.cache.MetaCacheSizeEstimators;
import org.apache.doris.connector.cache.ScopePath;

import org.apache.paimon.catalog.Identifier;

import java.util.Collection;
import java.util.Collections;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Per-catalog cache of a paimon table's LATEST snapshot id and LATEST schema id, keyed by {@link Identifier}
 * (db.table).
 *
 * <p>Restores the legacy {@code PaimonExternalMetaCache} table-cache semantics that the SPI cutover dropped
 * (test_paimon_table_meta_cache): within the TTL a paimon catalog serves a STABLE (possibly stale)
 * latest-snapshot id across queries, so a query-begin pin
 * ({@link PaimonConnectorMetadata#beginQuerySnapshot}) reads the SAME snapshot until the entry expires or is
 * invalidated by {@code REFRESH TABLE}/{@code REFRESH CATALOG}. The id flows through
 * {@code applySnapshot} -&gt; {@code scan.snapshot-id} -&gt; {@code Table.copy}, so an external write made
 * after the pin is not visible until refresh.
 *
 * <p>Backed by the shared {@link MetaCache} framework (independent-copy meta-cache migration): an access-TTL
 * entry whose miss loader is supplied per query at {@link #getOrLoad}. TTL is
 * {@code meta.cache.paimon.table.ttl-second}: {@code 0} disables caching (every read goes live, matching the
 * legacy "no-cache" catalog); a positive value is Caffeine {@code expireAfterAccess} with a {@code maxSize}
 * capacity, and a pinned id that is read again after FE's refresh interval is reloaded in the background by the
 * connector's catalog-level loader, so a hot table moves to the newest snapshot within that interval; {@code -1}
 * keeps a pinned id without expiry or refresh until REFRESH. Manual miss-load is on so the loader runs OUTSIDE
 * Caffeine's compute lock (single-flight per key). Lives on the long-lived per-catalog {@link PaimonConnector},
 * mirroring {@link PaimonSchemaAtMemo}; a REFRESH CATALOG rebuilds the connector and thus the cache.
 *
 * <p>The latest schema is read right after the snapshot id and cached with it, as branch-4.x's latest-snapshot
 * projection did: a query binds its columns by it ({@code PaimonConnectorMetadata#beginQuerySnapshot}) and the
 * unpinned schema read that DESC and the FE schema cache use takes it too, so both see one schema until the pair
 * is reloaded or invalidated. A schema read live per statement would let a query bind a column that DESC no longer
 * lists after an external rename, until REFRESH under ttl-second=-1.
 */
final class PaimonLatestSnapshotCache {

    /**
     * A table's latest snapshot id (-1 when it has none) and the latest schema read with it (empty for a
     * non-DataTable backend or a table without schema). The schema itself, not only its id, is kept: a statement
     * validates it against the schema file it captures, which detects a table re-created under the same name.
     */
    static final class LatestPin {
        final long snapshotId;
        final Optional<PaimonCatalogOps.PaimonSchemaSnapshot> schema;

        LatestPin(long snapshotId, Optional<PaimonCatalogOps.PaimonSchemaSnapshot> schema) {
            this.snapshotId = snapshotId;
            this.schema = schema;
        }

        long schemaId() {
            return schema.map(PaimonCatalogOps.PaimonSchemaSnapshot::schemaId).orElse(-1L);
        }
    }

    private final CatalogMetaCache owner;
    private final MetaCache<Identifier, LatestPin> entry;

    PaimonLatestSnapshotCache(long ttlSeconds, int maxSize) {
        this(CatalogMetaCache.unmanaged(), ttlSeconds, maxSize);
    }

    PaimonLatestSnapshotCache(CatalogMetaCache owner, long ttlSeconds, int maxSize) {
        this(owner, definition(ttlSeconds, maxSize));
    }

    /**
     * {@code refreshLoader} reads a table's latest pin from the identifier alone, at catalog level: it runs on a
     * background thread after the query that cached the pin has ended.
     */
    PaimonLatestSnapshotCache(CatalogMetaCache owner, long ttlSeconds, int maxSize,
            Function<Identifier, LatestPin> refreshLoader) {
        this(owner, definition(ttlSeconds, maxSize).loader(refreshLoader).autoRefresh());
    }

    private PaimonLatestSnapshotCache(CatalogMetaCache owner,
            MetaCacheDefinition.Builder<Identifier, LatestPin> def) {
        this.owner = owner;
        this.entry = owner.create(def.build());
    }

    private static MetaCacheDefinition.Builder<Identifier, LatestPin> definition(long ttlSeconds, int maxSize) {
        return MetaCacheDefinition.<Identifier, LatestPin>builder("paimon-latest-snapshot",
                        CacheSpec.of(true, ttlSeconds, maxSize),
                        id -> ScopePath.table(id.getDatabaseName(), id.getObjectName()))
                // A wide schema's fields would exhaust the visit budget of a whole-value walk.
                .sizeEstimator(MetaCacheSizeEstimators.reflectivePerElement(pin -> pin.schema
                        .map(schema -> Collections.<Collection<?>>singletonList(schema.fields()))
                        .orElse(Collections.emptyList())));
    }

    /** Caching is off only for ttl-second = 0, meaning "always read live". */
    boolean isEnabled() {
        return entry.isEnabled();
    }

    /**
     * Returns the cached latest pin for {@code identifier} if present and unexpired, else runs {@code loader} (the
     * live read of both ids), caches the result and returns it. When caching is disabled ({@link #isEnabled()} is
     * false) {@code loader} runs every call and nothing is cached. A hit refreshes the entry's expiry
     * (access-based). The loader runs OUTSIDE Caffeine's compute lock (single-flight per key); a disabled entry
     * bypasses the cache entirely and always loads.
     */
    LatestPin getOrLoad(Identifier identifier, Supplier<LatestPin> loader) {
        return entry.get(identifier, ignored -> loader.get());
    }

    /** Drops the cached entry for one table so the next read goes live (REFRESH TABLE). */
    void invalidate(Identifier identifier) {
        owner.invalidateTable(identifier.getDatabaseName(), identifier.getObjectName());
    }

    /**
     * Drops every cached entry for one database so the next read of any of its tables goes live
     * (REFRESH DATABASE / a Doris-issued DROP DATABASE). Entries are keyed by
     * {@code Identifier.create(db, table)} (see {@code PaimonConnectorMetadata.beginQuerySnapshot}), so a
     * db match is {@code getDatabaseName()} equality.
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
}
