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

package org.apache.doris.common.cache;

import org.apache.doris.catalog.Env;
import org.apache.doris.cluster.ClusterNamespace;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.SqlCacheContext.FullTableName;
import org.apache.doris.qe.GlobalVariable;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * Process-local metadata revisions shared by SQL cache dependencies, independent of data versions.
 *
 * <p>Why weak values: keeping a permanent tableId/name -> version map would leak memory as temporary
 * or dropped tables accumulate. With {@code weakValues()}, a revision cell stays alive while any
 * in-flight query snapshot or cached {@code SqlCacheContext} holds a strong reference to it, and is
 * automatically reclaimed by GC once no query or cache entry references that scope.
 *
 * <p>Why two maps ({@code tableIds} and {@code names}): EditLog replay and refresh hooks do not
 * always have both identities—some logs only carry {@code tableId} after a table is dropped/renamed,
 * while cold external table refreshes and database/catalog invalidations only carry names.
 *
 * <p>Why pre-resolution watching ({@link Snapshot#watchTableName} / {@link Snapshot#watchTable})
 * instead of a global counter or hash stripes: registering exact weak-value cells before resolving
 * table metadata (and before acquiring table read locks for internal tables/MTMVs) ensures any
 * concurrent invalidation on the same scope hits an existing cell directly, with zero cross-table
 * interference and zero false misses from unrelated concurrent DDL.
 */
public final class SqlCacheMetadataVersions {
    private final AtomicLong all = new AtomicLong();
    private final Predicate<String> dbNameCaseInsensitive;
    private final Predicate<String> tableNameCaseInsensitive;
    // Each revision cell is strongly retained by live Snapshots (in-flight queries and cached
    // SqlCacheContexts). Unused scopes are collected by GC without retaining tombstones.
    private final Cache<Long, AtomicLong> tableIds = Caffeine.newBuilder().weakValues().build();
    private final Cache<FullTableName, AtomicLong> names = Caffeine.newBuilder().weakValues().build();

    public SqlCacheMetadataVersions() {
        this(SqlCacheMetadataVersions::defaultDbNameCaseInsensitive,
                SqlCacheMetadataVersions::defaultTableNameCaseInsensitive);
    }

    SqlCacheMetadataVersions(Predicate<String> tableNameCaseInsensitive) {
        this(ignored -> false, tableNameCaseInsensitive);
    }

    SqlCacheMetadataVersions(Predicate<String> dbNameCaseInsensitive,
            Predicate<String> tableNameCaseInsensitive) {
        this.dbNameCaseInsensitive = dbNameCaseInsensitive;
        this.tableNameCaseInsensitive = tableNameCaseInsensitive;
    }

    private static boolean defaultDbNameCaseInsensitive(String catalogName) {
        Env env = Env.getCurrentEnv();
        if (env == null || env.getCatalogMgr() == null) {
            return false;
        }
        CatalogIf<?> catalog = catalogName == null ? null : env.getCatalogMgr().getCatalog(catalogName);
        if (catalog instanceof ExternalCatalog) {
            ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
            if (externalCatalog.getCatalogProperty() == null) {
                return false;
            }
            return externalCatalog.getLowerCaseDatabaseNames() != 0
                    || Boolean.parseBoolean(externalCatalog.getLowerCaseMetaNames());
        }
        return catalog != null && catalog.getLowerCaseDatabaseNames() != 0;
    }

    private static boolean defaultTableNameCaseInsensitive(String catalogName) {
        Env env = Env.getCurrentEnv();
        if (env == null || env.getCatalogMgr() == null) {
            return GlobalVariable.lowerCaseTableNames != 0;
        }
        CatalogIf<?> catalog = catalogName == null ? null : env.getCatalogMgr().getCatalog(catalogName);
        if (catalog instanceof ExternalCatalog) {
            ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
            if (externalCatalog.getCatalogProperty() == null) {
                return GlobalVariable.lowerCaseTableNames != 0;
            }
            return externalCatalog.getLowerCaseTableNames() != 0
                    || Boolean.parseBoolean(externalCatalog.getLowerCaseMetaNames());
        }
        return (catalog != null ? catalog.getLowerCaseTableNames() : GlobalVariable.lowerCaseTableNames) != 0;
    }

    private static String normalizeIdentifier(String catalogName, String value) {
        // Match each catalog resolver's own whole-string lowercasing rule:
        // InternalCatalog/Database uses the JVM default locale, while ExternalCatalog/NameCacheValue
        // uses Locale.ROOT. Whole-string lowercasing also handles expanding (e.g. U+0130) and
        // supplementary-plane (e.g. U+10400/U+10428) Unicode names consistently.
        return InternalCatalog.INTERNAL_CATALOG_NAME.equals(catalogName)
                ? value.toLowerCase()
                : value.toLowerCase(Locale.ROOT);
    }

    private FullTableName normalizeName(FullTableName name) {
        if (name == null) {
            return null;
        }
        String db = name.db;
        if (db != null) {
            // Only strip the legacy default_cluster prefix; preserve literal colon namespaces
            // such as Iceberg REST namespaces (`east:sales` vs `west:sales`).
            if (db.startsWith("default_cluster:")) {
                db = ClusterNamespace.getNameFromFullName(db);
            }
            if (dbNameCaseInsensitive.test(name.catalog)) {
                db = normalizeIdentifier(name.catalog, db);
            }
        }
        String table = name.table;
        if (table != null && tableNameCaseInsensitive.test(name.catalog)) {
            table = normalizeIdentifier(name.catalog, table);
        }
        if (Objects.equals(db, name.db) && Objects.equals(table, name.table)) {
            return name;
        }
        return new FullTableName(name.catalog, db, table);
    }

    private boolean matchesRequestedName(FullTableName canonical, FullTableName normalizedCanonical,
            FullTableName requested, FullTableName normalizedRequested) {
        if (normalizedCanonical == null || normalizedRequested == null) {
            return false;
        }
        if (normalizedCanonical.equals(normalizedRequested)) {
            return true;
        }
        // External session resolvers (e.g. iceberg.rest.session=user) use String.equalsIgnoreCase,
        // which equates aliases like 'ıtems'/'Items' or 'ς'/'Σ' that Locale.ROOT keeps distinct.
        if (canonical == null || requested == null || !Objects.equals(canonical.catalog, requested.catalog)) {
            return false;
        }
        boolean dbMatches = Objects.equals(normalizedCanonical.db, normalizedRequested.db)
                || (dbNameCaseInsensitive.test(canonical.catalog)
                && canonical.db != null && canonical.db.equalsIgnoreCase(requested.db));
        boolean tableMatches = Objects.equals(normalizedCanonical.table, normalizedRequested.table)
                || (tableNameCaseInsensitive.test(canonical.catalog)
                && canonical.table != null && canonical.table.equalsIgnoreCase(requested.table));
        return dbMatches && tableMatches;
    }

    public Snapshot snapshot() {
        return new Snapshot();
    }

    public void invalidateTable(long tableId, FullTableName name) {
        if (tableId != -1L) {
            advance(tableIds.getIfPresent(tableId));
        }
        if (name != null) {
            advance(names.getIfPresent(normalizeName(name)));
        }
    }

    public void invalidateNamespace(String catalog, String database) {
        advance(names.getIfPresent(normalizeName(new FullTableName(catalog, database, null))));
    }

    public void invalidateAll() {
        all.incrementAndGet();
    }

    private static void advance(AtomicLong version) {
        // Name-only/cold logs must not allocate revision cells when no query depends on that scope.
        if (version != null) {
            version.incrementAndGet();
        }
    }

    /**
     * One query's captured metadata revisions; no query/context is registered with the revision owner.
     *
     * <p>Two-phase capture separates speculative collection from actual cache dependencies:
     * <ol>
     *   <li>Before table resolution / read locking, {@link #watchTableName} and {@link #watchTable}
     *       record baseline versions in the temporary {@code watched} map (including candidate MTMVs
     *       that may not be selected by rewrite).</li>
     *   <li>When binding or final scan collection confirms a table/MTMV is actually used,
     *       {@link #addTable} promotes its pre-resolution baseline from {@code watched} into
     *       {@code dependencies}.</li>
     *   <li>Before cache publication, {@link #clearWatched} discards {@code watched} so unselected
     *       candidate MTMVs neither bloat cached entries nor cause false invalidations.</li>
     * </ol>
     *
     * <p>If an invalidation races between {@code isCurrent()} in {@code publishIfDependenciesValid}
     * and {@code sqlCaches.put}, the shared {@code AtomicLong} cell has already been incremented while
     * the cached snapshot retains the older baseline; the next lookup's {@code isCurrent()} check
     * immediately detects the mismatch and evicts the stale entry.
     */
    public final class Snapshot {
        private final long allVersion = all.get();
        private boolean valid = true;
        private Map<AtomicLong, Long> watched;
        // Maps each resolved tableId to the normalized lookup name(s) used to resolve it before locking.
        // Keeping this association ensures addTable() also promotes the pre-lookup name watch into
        // dependencies (catching ABA renames or swaps) instead of discarding it in clearWatched().
        private Map<Long, Set<FullTableName>> watchedLookupNames;
        // Tracks tableIds whose lookup name already disagreed with their canonical name during
        // watchTable(). Keeping this scoped per tableId ensures a concurrent rename of an unused
        // speculative MTMV candidate does not poison the query unless that tableId is promoted.
        private Set<Long> mismatchedWatchedTableIds;
        private final Map<AtomicLong, Long> dependencies = new LinkedHashMap<>();

        /** Pre-register name/db/catalog cells before resolving a table from catalog or meta cache. */
        public void watchTableName(FullTableName name) {
            if (name == null) {
                return;
            }
            watchNormalizedTableName(normalizeName(name));
        }

        private void watchNormalizedTableName(FullTableName normalized) {
            if (normalized == null) {
                return;
            }
            watch(names.get(normalized, ignored -> new AtomicLong()));
            watch(names.get(new FullTableName(normalized.catalog, normalized.db, null), ignored -> new AtomicLong()));
            watch(names.get(new FullTableName(normalized.catalog, null, null), ignored -> new AtomicLong()));
        }

        /** Pre-register tableId and canonical name cells before acquiring read locks or reading metadata. */
        public void watchTable(long tableId, FullTableName name) {
            watchTable(tableId, name, null);
        }

        /**
         * Pre-register tableId and canonical name cells, and verify that the resolved table still
         * matches the requested lookup name under the catalog's case-sensitivity rules.
         *
         * <p>If a concurrent leader rename (which may notify with only the new name) or table swap
         * changed the object's name between {@code RelationUtil.getTable()} and this call, marking
         * the snapshot invalid immediately rejects cache publication regardless of which name the
         * invalidation hook reported.
         */
        public void watchTable(long tableId, FullTableName name, FullTableName lookupName) {
            watchTable(tableId, name, lookupName, null);
        }

        /**
         * Pre-register tableId and canonical name cells while always retaining the exact requested
         * {@code lookupName}. When {@code sysBaseLookupName} is provided (system-table fallback
         * such as {@code t$snapshots} -> {@code t}), a canonical match against that base name is
         * not treated as a rename mismatch, while {@code lookupName} is still retained and promoted
         * so a real table literally named {@code t$snapshots} that was renamed to {@code t} is
         * still invalidated via its pre-lookup watch.
         */
        public void watchTable(long tableId, FullTableName name, FullTableName lookupName,
                FullTableName sysBaseLookupName) {
            FullTableName normalizedCanonical = normalizeName(name);
            FullTableName normalizedLookup = normalizeName(lookupName);
            FullTableName normalizedSysBase = normalizeName(sysBaseLookupName);
            boolean matchesExpected = matchesRequestedName(name, normalizedCanonical, lookupName, normalizedLookup)
                    || matchesRequestedName(name, normalizedCanonical, sysBaseLookupName, normalizedSysBase);
            boolean mismatch = normalizedLookup != null && !matchesExpected;
            if (mismatch) {
                if (tableId != -1L) {
                    if (mismatchedWatchedTableIds == null) {
                        mismatchedWatchedTableIds = new LinkedHashSet<>();
                    }
                    mismatchedWatchedTableIds.add(tableId);
                } else {
                    valid = false;
                }
            }
            if (tableId != -1L) {
                watch(tableIds.get(tableId, ignored -> new AtomicLong()));
                if (normalizedLookup != null) {
                    if (watchedLookupNames == null) {
                        watchedLookupNames = new LinkedHashMap<>();
                    }
                    watchedLookupNames.computeIfAbsent(tableId, ignored -> new LinkedHashSet<>()).add(normalizedLookup);
                }
            }
            if (normalizedCanonical != null) {
                watchNormalizedTableName(normalizedCanonical);
            }
            if (normalizedLookup != null && !normalizedLookup.equals(normalizedCanonical)) {
                watchNormalizedTableName(normalizedLookup);
            }
        }

        /** Promote a confirmed table dependency into {@code dependencies}, preserving its watched baseline. */
        public void addTable(long tableId, FullTableName name) {
            FullTableName normalized = normalizeName(name);
            if (tableId != -1L) {
                if (mismatchedWatchedTableIds != null && mismatchedWatchedTableIds.contains(tableId)) {
                    valid = false;
                }
                promote(tableIds.get(tableId, ignored -> new AtomicLong()));
                if (watchedLookupNames != null) {
                    Set<FullTableName> lookupNames = watchedLookupNames.get(tableId);
                    if (lookupNames != null) {
                        for (FullTableName lookupName : lookupNames) {
                            if (!lookupName.equals(normalized)) {
                                promoteNormalizedNameScopes(lookupName);
                            }
                        }
                    }
                }
            }
            promoteNormalizedNameScopes(normalized);
        }

        /** Release temporary pre-resolution watches before retaining this snapshot in the SQL cache. */
        public void clearWatched() {
            watched = null;
            watchedLookupNames = null;
            mismatchedWatchedTableIds = null;
        }

        boolean hasWatched() {
            return watched != null || watchedLookupNames != null || mismatchedWatchedTableIds != null;
        }

        private void promoteNormalizedNameScopes(FullTableName normalized) {
            if (normalized == null) {
                return;
            }
            promote(names.get(normalized, ignored -> new AtomicLong()));
            promote(names.get(new FullTableName(normalized.catalog, normalized.db, null),
                    ignored -> new AtomicLong()));
            promote(names.get(new FullTableName(normalized.catalog, null, null), ignored -> new AtomicLong()));
        }

        private void watch(AtomicLong version) {
            if (watched == null) {
                watched = new LinkedHashMap<>();
            }
            watched.putIfAbsent(version, version.get());
        }

        private void promote(AtomicLong version) {
            // Preserve the baseline observed before table resolution/locking if watched, so any
            // concurrent invalidation between collection and late addTable (e.g. MTMV) is caught.
            Long baseline = watched != null ? watched.get(version) : null;
            dependencies.putIfAbsent(version, baseline != null ? baseline : version.get());
        }

        public boolean isCurrent() {
            if (!valid || allVersion != all.get()) {
                return false;
            }
            for (Map.Entry<AtomicLong, Long> dependency : dependencies.entrySet()) {
                if (dependency.getKey().get() != dependency.getValue()) {
                    return false;
                }
            }
            return true;
        }
    }
}
