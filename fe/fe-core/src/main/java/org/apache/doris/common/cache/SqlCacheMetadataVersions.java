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
import java.util.function.Function;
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
    enum CaseFoldMode {
        EXACT,
        DEFAULT_LOCALE,
        ROOT_LOCALE,
        EQUALS_IGNORE_CASE,
        INVALID
    }

    private static final CatalogFoldPolicy INVALID_POLICY = new CatalogFoldPolicy(
            CaseFoldMode.INVALID, CaseFoldMode.INVALID, false, CaseFoldMode.INVALID, CaseFoldMode.INVALID, -1);

    private static final class CatalogFoldPolicy {
        final CaseFoldMode dbMode;
        final CaseFoldMode tableMode;
        final boolean coldExternal;
        final CaseFoldMode coldLiveDbMode;
        final CaseFoldMode coldLiveTableMode;
        final int configFingerprint;

        private CatalogFoldPolicy(CaseFoldMode dbMode, CaseFoldMode tableMode,
                boolean coldExternal, CaseFoldMode coldLiveDbMode, CaseFoldMode coldLiveTableMode,
                int configFingerprint) {
            this.dbMode = dbMode;
            this.tableMode = tableMode;
            this.coldExternal = coldExternal;
            this.coldLiveDbMode = coldLiveDbMode;
            this.coldLiveTableMode = coldLiveTableMode;
            this.configFingerprint = configFingerprint;
        }

        boolean isInvalid() {
            return dbMode == CaseFoldMode.INVALID || tableMode == CaseFoldMode.INVALID;
        }

        boolean usesFoldedLookup() {
            return dbMode == CaseFoldMode.EQUALS_IGNORE_CASE || tableMode == CaseFoldMode.EQUALS_IGNORE_CASE;
        }

        boolean coldUsesFoldedLookup() {
            return coldExternal && (coldLiveDbMode == CaseFoldMode.EQUALS_IGNORE_CASE
                    || coldLiveTableMode == CaseFoldMode.EQUALS_IGNORE_CASE);
        }

        int packedModes() {
            return packModes(dbMode, tableMode);
        }
    }

    private final AtomicLong all = new AtomicLong();
    private final Function<String, CaseFoldMode> dbCaseFoldMode;
    private final Function<String, CaseFoldMode> tableCaseFoldMode;
    private final boolean customCaseFoldModes;
    // Each revision cell is strongly retained by live Snapshots (in-flight queries and cached
    // SqlCacheContexts). Unused scopes are collected by GC without retaining tombstones.
    private final Cache<Long, AtomicLong> tableIds = Caffeine.newBuilder().weakValues().build();
    private final Cache<FullTableName, AtomicLong> names = Caffeine.newBuilder().weakValues().build();
    // Lookup-time-only folded cells for live equalsIgnoreCase catalogs (e.g. `ς` matching `Σ`),
    // split into two tiers so distinct canonical objects (`I` vs `ı`) never interfere even in-flight:
    // - canonicalFoldedNames is advanced by ALL invalidations (including resolved canonical DDL and
    //   resolved refreshes), and checked ONLY by queries that resolved through a live alias.
    // - unresolvedFoldedNames is advanced ONLY by unresolved name-only table invalidations
    //   (tableId == -1L, which may rebind a lookup), and checked by both exact and alias lookups
    //   until clearWatched() discards temporary watches.
    private final Cache<FullTableName, AtomicLong> canonicalFoldedNames = Caffeine.newBuilder().weakValues().build();
    private final Cache<FullTableName, AtomicLong> unresolvedFoldedNames = Caffeine.newBuilder().weakValues().build();

    public SqlCacheMetadataVersions() {
        this.dbCaseFoldMode = null;
        this.tableCaseFoldMode = null;
        this.customCaseFoldModes = false;
    }

    SqlCacheMetadataVersions(Predicate<String> tableNameCaseInsensitive) {
        this(ignored -> false, tableNameCaseInsensitive);
    }

    SqlCacheMetadataVersions(Predicate<String> dbNameCaseInsensitive,
            Predicate<String> tableNameCaseInsensitive) {
        this.dbCaseFoldMode = catalog -> dbNameCaseInsensitive.test(catalog)
                ? defaultNonExactMode(catalog) : CaseFoldMode.EXACT;
        this.tableCaseFoldMode = catalog -> tableNameCaseInsensitive.test(catalog)
                ? defaultNonExactMode(catalog) : CaseFoldMode.EXACT;
        this.customCaseFoldModes = true;
    }

    private SqlCacheMetadataVersions(Function<String, CaseFoldMode> dbCaseFoldMode,
            Function<String, CaseFoldMode> tableCaseFoldMode, boolean explicitModes) {
        this.dbCaseFoldMode = dbCaseFoldMode;
        this.tableCaseFoldMode = tableCaseFoldMode;
        this.customCaseFoldModes = explicitModes;
    }

    static SqlCacheMetadataVersions withCaseFoldModes(Function<String, CaseFoldMode> dbCaseFoldMode,
            Function<String, CaseFoldMode> tableCaseFoldMode) {
        return new SqlCacheMetadataVersions(dbCaseFoldMode, tableCaseFoldMode, true);
    }

    private static CaseFoldMode defaultNonExactMode(String catalogName) {
        return InternalCatalog.INTERNAL_CATALOG_NAME.equals(catalogName)
                ? CaseFoldMode.DEFAULT_LOCALE : CaseFoldMode.ROOT_LOCALE;
    }

    static CaseFoldMode tableCaseFoldModeForCatalog(CatalogIf<?> catalog, String catalogName) {
        if (catalog instanceof ExternalCatalog) {
            ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
            if (externalCatalog.getCatalogProperty() == null) {
                return GlobalVariable.lowerCaseTableNames != 0 ? CaseFoldMode.ROOT_LOCALE : CaseFoldMode.EXACT;
            }
            int mode = externalCatalog.getLowerCaseTableNames();
            if (mode == 0) {
                return CaseFoldMode.EXACT;
            }
            if (mode == 1) {
                // Both cached and live ExternalDatabase.matchesLocalTableName use Locale.ROOT for mode 1.
                return CaseFoldMode.ROOT_LOCALE;
            }
            return externalCatalog.usesLiveCaseInsensitiveLookup()
                    ? CaseFoldMode.EQUALS_IGNORE_CASE : CaseFoldMode.ROOT_LOCALE;
        }
        int mode = catalog != null ? catalog.getLowerCaseTableNames() : GlobalVariable.lowerCaseTableNames;
        return mode != 0 ? defaultNonExactMode(catalogName) : CaseFoldMode.EXACT;
    }

    private CaseFoldMode safeCustomMode(Function<String, CaseFoldMode> fn, String catalogName) {
        try {
            CaseFoldMode mode = fn.apply(catalogName);
            return mode != null ? mode : CaseFoldMode.INVALID;
        } catch (RuntimeException e) {
            return CaseFoldMode.INVALID;
        }
    }

    private CatalogFoldPolicy resolveCatalogFoldPolicy(String catalogName) {
        if (customCaseFoldModes) {
            CaseFoldMode dbMode = safeCustomMode(dbCaseFoldMode, catalogName);
            CaseFoldMode tableMode = safeCustomMode(tableCaseFoldMode, catalogName);
            return new CatalogFoldPolicy(dbMode, tableMode, false, dbMode, tableMode, packModes(dbMode, tableMode));
        }
        try {
            Env env = Env.getCurrentEnv();
            CatalogIf<?> catalog = (env == null || env.getCatalogMgr() == null || catalogName == null)
                    ? null : env.getCatalogMgr().getCatalog(catalogName);
            if (catalog instanceof ExternalCatalog) {
                ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
                if (externalCatalog.getCatalogProperty() == null) {
                    CaseFoldMode tableMode = GlobalVariable.lowerCaseTableNames != 0
                            ? CaseFoldMode.ROOT_LOCALE : CaseFoldMode.EXACT;
                    return new CatalogFoldPolicy(CaseFoldMode.EXACT, tableMode, false,
                            CaseFoldMode.EXACT, tableMode, packModes(CaseFoldMode.EXACT, tableMode));
                }
                int dbLower = externalCatalog.getLowerCaseDatabaseNames();
                int tableLower = externalCatalog.getLowerCaseTableNames();
                boolean metaLower = Boolean.parseBoolean(externalCatalog.getLowerCaseMetaNames());
                int configFingerprint = (dbLower << 4) | (tableLower << 1) | (metaLower ? 1 : 0);

                CaseFoldMode cachedDbMode = dbLower == 0 ? CaseFoldMode.EXACT : CaseFoldMode.ROOT_LOCALE;
                CaseFoldMode cachedTableMode = tableLower == 0 ? CaseFoldMode.EXACT : CaseFoldMode.ROOT_LOCALE;
                CaseFoldMode liveDbMode = dbLower == 0
                        ? (metaLower ? CaseFoldMode.EQUALS_IGNORE_CASE : CaseFoldMode.EXACT)
                        : (dbLower == 1 ? CaseFoldMode.DEFAULT_LOCALE : CaseFoldMode.EQUALS_IGNORE_CASE);
                CaseFoldMode liveTableMode = tableLower == 0
                        ? CaseFoldMode.EXACT
                        : (tableLower == 1 ? CaseFoldMode.ROOT_LOCALE : CaseFoldMode.EQUALS_IGNORE_CASE);

                // Query usesLiveCaseInsensitiveLookup() at most once, and only when live vs cached
                // folding modes actually differ.
                boolean liveDiffersFromCached = liveDbMode != cachedDbMode || liveTableMode != cachedTableMode;
                boolean live = liveDiffersFromCached && externalCatalog.usesLiveCaseInsensitiveLookup();
                // A cold plugin catalog has not initialized its connector yet, so supportsUserSession()
                // returns false before lookup and may flip to true upon connector initialization.
                boolean coldExternal = liveDiffersFromCached && !live && !externalCatalog.isInitialized();
                CaseFoldMode dbMode = live ? liveDbMode : cachedDbMode;
                CaseFoldMode tableMode = live ? liveTableMode : cachedTableMode;
                return new CatalogFoldPolicy(
                        dbMode, tableMode, coldExternal, liveDbMode, liveTableMode, configFingerprint);
            }
            CaseFoldMode dbMode = catalog != null && catalog.getLowerCaseDatabaseNames() != 0
                    ? CaseFoldMode.DEFAULT_LOCALE : CaseFoldMode.EXACT;
            int tableLower = catalog != null ? catalog.getLowerCaseTableNames() : GlobalVariable.lowerCaseTableNames;
            CaseFoldMode tableMode = tableLower != 0 ? defaultNonExactMode(catalogName) : CaseFoldMode.EXACT;
            return new CatalogFoldPolicy(dbMode, tableMode, false, dbMode, tableMode, packModes(dbMode, tableMode));
        } catch (RuntimeException e) {
            return INVALID_POLICY;
        }
    }

    private static String foldEqualsIgnoreCase(String value) {
        // Fold by Unicode code point to match String.equalsIgnoreCase (including Greek final sigma
        // 'ς'/'Σ', dotless 'ı'/'I', and supplementary-plane pairs like U+10400/U+10428) so live
        // pre-lookup watches and REFRESH invalidations always land on the exact same cell.
        StringBuilder sb = null;
        for (int i = 0; i < value.length(); ) {
            int cp = value.codePointAt(i);
            int folded = Character.toLowerCase(Character.toUpperCase(cp));
            int charCount = Character.charCount(cp);
            if (folded != cp) {
                if (sb == null) {
                    sb = new StringBuilder(value.length());
                    sb.append(value, 0, i);
                }
                sb.appendCodePoint(folded);
            } else if (sb != null) {
                sb.append(value, i, i + charCount);
            }
            i += charCount;
        }
        return sb == null ? value : sb.toString();
    }

    private static String normalizeIdentifier(CaseFoldMode mode, String value) {
        switch (mode) {
            case DEFAULT_LOCALE:
                return value.toLowerCase();
            case ROOT_LOCALE:
            case EQUALS_IGNORE_CASE:
                // Live EQUALS_IGNORE_CASE catalogs require distinct Locale.ROOT lowercased names within
                // a listing, so Locale.ROOT keeps distinct canonical objects (`I` -> `i` vs `ı` -> `ı`)
                // isolated while ensuring case-variant invalidations (`Orders` vs `orders`) still hit.
                return value.toLowerCase(Locale.ROOT);
            case EXACT:
            default:
                return value;
        }
    }

    private static String foldLookupIdentifier(CaseFoldMode mode, String value) {
        if (mode == CaseFoldMode.EQUALS_IGNORE_CASE) {
            return foldEqualsIgnoreCase(value);
        }
        return normalizeIdentifier(mode, value);
    }

    private static FullTableName normalizeName(FullTableName name, CaseFoldMode dbMode, CaseFoldMode tableMode) {
        if (name == null) {
            return null;
        }
        String db = name.db != null ? normalizeIdentifier(dbMode, name.db) : null;
        String table = name.table != null ? normalizeIdentifier(tableMode, name.table) : null;
        if (Objects.equals(db, name.db) && Objects.equals(table, name.table)) {
            return name;
        }
        return new FullTableName(name.catalog, db, table);
    }

    private static FullTableName foldLookupName(FullTableName name, CaseFoldMode dbMode, CaseFoldMode tableMode) {
        if (name == null) {
            return null;
        }
        String db = name.db != null ? foldLookupIdentifier(dbMode, name.db) : null;
        String table = name.table != null ? foldLookupIdentifier(tableMode, name.table) : null;
        if (Objects.equals(db, name.db) && Objects.equals(table, name.table)) {
            return name;
        }
        return new FullTableName(name.catalog, db, table);
    }

    private static int packModes(CaseFoldMode dbMode, CaseFoldMode tableMode) {
        return (dbMode.ordinal() << 4) | tableMode.ordinal();
    }

    public Snapshot snapshot() {
        return new Snapshot();
    }

    public void invalidateTable(long tableId, FullTableName name) {
        boolean resolvedCanonical = tableId != -1L;
        if (resolvedCanonical) {
            advance(tableIds.getIfPresent(tableId));
        }
        if (name != null) {
            CatalogFoldPolicy policy = resolveCatalogFoldPolicy(name.catalog);
            FullTableName normalized = normalizeName(name, policy.dbMode, policy.tableMode);
            advance(names.getIfPresent(normalized));
            if (policy.usesFoldedLookup()) {
                FullTableName folded = foldLookupName(name, policy.dbMode, policy.tableMode);
                advance(canonicalFoldedNames.getIfPresent(folded));
                if (!resolvedCanonical) {
                    advance(unresolvedFoldedNames.getIfPresent(folded));
                }
            } else if (policy.coldExternal) {
                FullTableName liveNormalized = normalizeName(name, policy.coldLiveDbMode, policy.coldLiveTableMode);
                if (!liveNormalized.equals(normalized)) {
                    advance(names.getIfPresent(liveNormalized));
                }
                if (policy.coldUsesFoldedLookup()) {
                    FullTableName folded = foldLookupName(name, policy.coldLiveDbMode, policy.coldLiveTableMode);
                    advance(canonicalFoldedNames.getIfPresent(folded));
                    if (!resolvedCanonical) {
                        advance(unresolvedFoldedNames.getIfPresent(folded));
                    }
                }
            }
        }
    }

    /**
     * Advance only existing revision cells for {@code tableId} / {@code name}. With pre-resolution
     * watching there is no FE-wide counter, so this delegates directly to {@link #invalidateTable}.
     */
    public void invalidateExistingTable(long tableId, FullTableName name) {
        invalidateTable(tableId, name);
    }

    public void invalidateNamespace(String catalog, String database) {
        CatalogFoldPolicy policy = resolveCatalogFoldPolicy(catalog);
        FullTableName namespace = new FullTableName(catalog, database, null);
        FullTableName normalized = normalizeName(namespace, policy.dbMode, policy.tableMode);
        advance(names.getIfPresent(normalized));
        if (policy.usesFoldedLookup()) {
            advance(canonicalFoldedNames.getIfPresent(foldLookupName(namespace, policy.dbMode, policy.tableMode)));
        } else if (policy.coldExternal) {
            FullTableName liveNormalized = normalizeName(namespace, policy.coldLiveDbMode, policy.coldLiveTableMode);
            if (!liveNormalized.equals(normalized)) {
                advance(names.getIfPresent(liveNormalized));
            }
            if (policy.coldUsesFoldedLookup()) {
                advance(canonicalFoldedNames.getIfPresent(
                        foldLookupName(namespace, policy.coldLiveDbMode, policy.coldLiveTableMode)));
            }
        }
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

    private static final class WatchedLookup {
        private final FullTableName normalized;
        // Folded from the original requested qualifier before Locale.ROOT lowercasing, so
        // Unicode expansions such as U+0130 ('İ' -> "i\u0307") keep their equalsIgnoreCase fold.
        private final FullTableName folded;

        private WatchedLookup(FullTableName normalized, FullTableName folded) {
            this.normalized = normalized;
            this.folded = folded;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof WatchedLookup)) {
                return false;
            }
            WatchedLookup that = (WatchedLookup) o;
            return Objects.equals(normalized, that.normalized) && Objects.equals(folded, that.folded);
        }

        @Override
        public int hashCode() {
            return Objects.hash(normalized, folded);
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
        // Maps each resolved tableId to the lookup name(s) (normalized + original live fold) used
        // to resolve it before locking. Keeping both ensures addTable() promotes non-alias lookup
        // watches (catching ABA renames, swaps, and system-table fallbacks) while recognizing live
        // equalsIgnoreCase aliases (including U+0130 'İ' -> 'i') without retaining alias cells
        // permanently after clearWatched().
        private Map<Long, Set<WatchedLookup>> watchedLookupNames;
        // Allowed folded base-table targets for system-table fallback lookups (e.g. `orders$snapshots`
        // -> `Orders`), so addTable() distinguishes a legitimate fallback from a concurrent rename.
        private Map<Long, Set<FullTableName>> watchedSysBaseNames;
        // Keyed by normalizedCanonical for tableId == -1L watches so keyless tables get the same
        // rename/sys-table/folded-refresh protection without colliding across distinct tables.
        private Map<FullTableName, Set<WatchedLookup>> keylessWatchedLookupNames;
        private Map<FullTableName, Set<FullTableName>> keylessWatchedSysBaseNames;
        private Map<FullTableName, Set<AtomicLong>> keylessWatchedFoldedCells;
        // Records the (dbMode, tableMode) observed per initialized catalog, plus config fingerprints
        // observed while a plugin catalog was still cold (pre-connector initialization). Normal cold
        // -> initialized transition with an unchanged config fingerprint is allowed, while config
        // changes, post-init mode switches, or unreadable catalog properties mark invalidCatalogModes.
        private Map<String, Integer> watchedCatalogModes;
        private Map<String, Integer> coldCatalogFingerprints;
        private Set<String> invalidCatalogModes;
        // Lookup-time folded cells associated with each resolved tableId for live EQUALS_IGNORE_CASE
        // catalogs. Checked during addTable() and re-verified once more before clearWatched()
        // discards them, so published cache entries only track exact canonical identities.
        private Map<Long, Set<AtomicLong>> watchedTableFoldedCells;
        private Set<AtomicLong> promotedFoldedCells;
        // Tracks tableIds whose lookup name already disagreed with their canonical name during
        // watchTable(). Keeping this scoped per tableId ensures a concurrent rename of an unused
        // speculative MTMV candidate does not poison the query unless that tableId is promoted.
        private Set<Long> mismatchedWatchedTableIds;
        private final Map<AtomicLong, Long> dependencies = new LinkedHashMap<>();

        private void markInvalidCatalogMode(String catalogName) {
            if (invalidCatalogModes == null) {
                invalidCatalogModes = new LinkedHashSet<>();
            }
            invalidCatalogModes.add(catalogName);
        }

        private void recordOrVerifyCatalogPolicy(String catalogName, CatalogFoldPolicy policy) {
            if (catalogName == null) {
                return;
            }
            if (policy.isInvalid()) {
                markInvalidCatalogMode(catalogName);
                return;
            }
            if (policy.coldExternal) {
                if (coldCatalogFingerprints == null) {
                    coldCatalogFingerprints = new LinkedHashMap<>();
                }
                Integer prevFp = coldCatalogFingerprints.putIfAbsent(catalogName, policy.configFingerprint);
                if (prevFp != null && prevFp != policy.configFingerprint) {
                    markInvalidCatalogMode(catalogName);
                }
                if (watchedCatalogModes != null && watchedCatalogModes.containsKey(catalogName)) {
                    // Catalog reset back to uninitialized after an initialized observation.
                    markInvalidCatalogMode(catalogName);
                }
                return;
            }
            if (coldCatalogFingerprints != null) {
                Integer prevFp = coldCatalogFingerprints.get(catalogName);
                if (prevFp != null && prevFp != policy.configFingerprint) {
                    markInvalidCatalogMode(catalogName);
                    return;
                }
            }
            int current = policy.packedModes();
            if (watchedCatalogModes == null) {
                watchedCatalogModes = new LinkedHashMap<>();
            }
            Integer previous = watchedCatalogModes.putIfAbsent(catalogName, current);
            if (previous != null && previous != current) {
                markInvalidCatalogMode(catalogName);
            }
        }

        /** Pre-register name/db/catalog cells before resolving a table from catalog or meta cache. */
        public void watchTableName(FullTableName name) {
            if (name == null) {
                return;
            }
            CatalogFoldPolicy policy = resolveCatalogFoldPolicy(name.catalog);
            recordOrVerifyCatalogPolicy(name.catalog, policy);
            FullTableName normalized = normalizeName(name, policy.dbMode, policy.tableMode);
            watchNormalizedTableName(normalized);
            if (policy.usesFoldedLookup()) {
                FullTableName folded = foldLookupName(name, policy.dbMode, policy.tableMode);
                watchFoldedTableName(canonicalFoldedNames, folded, -1L, null);
                watchFoldedTableName(unresolvedFoldedNames, folded, -1L, null);
            } else if (policy.coldExternal) {
                // Before a cold plugin catalog initializes its connector, watch both its cached
                // and potential live-lookup cells so normal connector initialization admits the
                // first query while any concurrent refresh during init is still caught.
                FullTableName liveNormalized = normalizeName(name, policy.coldLiveDbMode, policy.coldLiveTableMode);
                if (!liveNormalized.equals(normalized)) {
                    watchNormalizedTableName(liveNormalized);
                }
                if (policy.coldUsesFoldedLookup()) {
                    FullTableName folded = foldLookupName(name, policy.coldLiveDbMode, policy.coldLiveTableMode);
                    watchFoldedTableName(canonicalFoldedNames, folded, -1L, null);
                    watchFoldedTableName(unresolvedFoldedNames, folded, -1L, null);
                }
            }
        }

        private void watchNormalizedTableName(FullTableName normalized) {
            if (normalized == null) {
                return;
            }
            watch(names.get(normalized, ignored -> new AtomicLong()));
            watch(names.get(new FullTableName(normalized.catalog, normalized.db, null), ignored -> new AtomicLong()));
            watch(names.get(new FullTableName(normalized.catalog, null, null), ignored -> new AtomicLong()));
        }

        private void watchFoldedTableName(Cache<FullTableName, AtomicLong> foldedCache, FullTableName folded,
                long associateTableId, FullTableName keylessCanonicalKey) {
            if (folded == null) {
                return;
            }
            AtomicLong tableCell = foldedCache.get(folded, ignored -> new AtomicLong());
            AtomicLong dbCell = foldedCache.get(
                    new FullTableName(folded.catalog, folded.db, null), ignored -> new AtomicLong());
            AtomicLong catalogCell = foldedCache.get(
                    new FullTableName(folded.catalog, null, null), ignored -> new AtomicLong());
            watch(tableCell);
            watch(dbCell);
            watch(catalogCell);
            if (associateTableId != -1L) {
                if (watchedTableFoldedCells == null) {
                    watchedTableFoldedCells = new LinkedHashMap<>();
                }
                Set<AtomicLong> cells = watchedTableFoldedCells.computeIfAbsent(
                        associateTableId, ignored -> new LinkedHashSet<>());
                cells.add(tableCell);
                cells.add(dbCell);
                cells.add(catalogCell);
            } else if (keylessCanonicalKey != null) {
                if (keylessWatchedFoldedCells == null) {
                    keylessWatchedFoldedCells = new LinkedHashMap<>();
                }
                Set<AtomicLong> cells = keylessWatchedFoldedCells.computeIfAbsent(
                        keylessCanonicalKey, ignored -> new LinkedHashSet<>());
                cells.add(tableCell);
                cells.add(dbCell);
                cells.add(catalogCell);
            }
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
            CatalogFoldPolicy namePolicy = name != null ? resolveCatalogFoldPolicy(name.catalog) : null;
            if (name != null) {
                recordOrVerifyCatalogPolicy(name.catalog, namePolicy);
            }
            CatalogFoldPolicy lookupPolicy = null;
            if (lookupName != null) {
                lookupPolicy = (name != null && Objects.equals(lookupName.catalog, name.catalog))
                        ? namePolicy : resolveCatalogFoldPolicy(lookupName.catalog);
                if (name == null || !Objects.equals(lookupName.catalog, name.catalog)) {
                    recordOrVerifyCatalogPolicy(lookupName.catalog, lookupPolicy);
                }
            }
            CatalogFoldPolicy sysBasePolicy = null;
            if (sysBaseLookupName != null) {
                if (name != null && Objects.equals(sysBaseLookupName.catalog, name.catalog)) {
                    sysBasePolicy = namePolicy;
                } else if (lookupName != null && Objects.equals(sysBaseLookupName.catalog, lookupName.catalog)) {
                    sysBasePolicy = lookupPolicy;
                } else {
                    sysBasePolicy = resolveCatalogFoldPolicy(sysBaseLookupName.catalog);
                }
            }

            FullTableName normalizedCanonical = name != null
                    ? normalizeName(name, namePolicy.dbMode, namePolicy.tableMode) : null;
            FullTableName normalizedLookup = lookupName != null
                    ? normalizeName(lookupName, lookupPolicy.dbMode, lookupPolicy.tableMode) : null;
            FullTableName foldedCanonical = name != null
                    ? foldLookupName(name, namePolicy.dbMode, namePolicy.tableMode) : null;
            FullTableName foldedLookup = lookupName != null
                    ? foldLookupName(lookupName, lookupPolicy.dbMode, lookupPolicy.tableMode) : null;
            FullTableName foldedSysBase = sysBaseLookupName != null
                    ? foldLookupName(sysBaseLookupName, sysBasePolicy.dbMode, sysBasePolicy.tableMode) : null;

            boolean matchesExpected = foldedCanonical != null
                    && (foldedCanonical.equals(foldedLookup)
                    || (foldedSysBase != null && foldedCanonical.equals(foldedSysBase)));
            boolean mismatch = foldedLookup != null && !matchesExpected;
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
                    watchedLookupNames.computeIfAbsent(tableId, ignored -> new LinkedHashSet<>())
                            .add(new WatchedLookup(normalizedLookup, foldedLookup));
                }
                if (foldedSysBase != null) {
                    if (watchedSysBaseNames == null) {
                        watchedSysBaseNames = new LinkedHashMap<>();
                    }
                    watchedSysBaseNames.computeIfAbsent(tableId, ignored -> new LinkedHashSet<>()).add(foldedSysBase);
                }
            } else if (normalizedCanonical != null) {
                if (keylessWatchedLookupNames == null) {
                    keylessWatchedLookupNames = new LinkedHashMap<>();
                }
                Set<WatchedLookup> keylessLookups = keylessWatchedLookupNames.computeIfAbsent(
                        normalizedCanonical, ignored -> new LinkedHashSet<>());
                keylessLookups.add(normalizedLookup != null
                        ? new WatchedLookup(normalizedLookup, foldedLookup)
                        : new WatchedLookup(normalizedCanonical, foldedCanonical));
                if (foldedSysBase != null) {
                    if (keylessWatchedSysBaseNames == null) {
                        keylessWatchedSysBaseNames = new LinkedHashMap<>();
                    }
                    keylessWatchedSysBaseNames.computeIfAbsent(
                            normalizedCanonical, ignored -> new LinkedHashSet<>()).add(foldedSysBase);
                }
            } else {
                valid = false;
            }
            FullTableName keylessKey = tableId == -1L ? normalizedCanonical : null;
            // Only alias lookups (e.g. `ς` -> `Σ`, `ı` -> `I`) need canonicalFoldedNames because
            // they did not watch canonical `names` before lookup; exact lookups (`I` -> `I`) already
            // watched canonical `names` and only need unresolvedFoldedNames against name-only rebinds.
            boolean usedLiveAlias = normalizedLookup != null && normalizedCanonical != null
                    && !normalizedLookup.equals(normalizedCanonical) && matchesExpected;
            if (normalizedCanonical != null) {
                watchNormalizedTableName(normalizedCanonical);
                if (namePolicy.usesFoldedLookup()) {
                    watchFoldedTableName(unresolvedFoldedNames, foldedCanonical, tableId, keylessKey);
                    if (usedLiveAlias) {
                        watchFoldedTableName(canonicalFoldedNames, foldedCanonical, tableId, keylessKey);
                    }
                }
            }
            if (normalizedLookup != null && !normalizedLookup.equals(normalizedCanonical)) {
                watchNormalizedTableName(normalizedLookup);
                if (lookupPolicy.usesFoldedLookup()) {
                    watchFoldedTableName(unresolvedFoldedNames, foldedLookup, tableId, keylessKey);
                    if (usedLiveAlias) {
                        watchFoldedTableName(canonicalFoldedNames, foldedLookup, tableId, keylessKey);
                    }
                }
            }
        }

        private void checkAndRecordPromotedFoldedCell(AtomicLong cell) {
            if (cell == null || watched == null) {
                return;
            }
            Long baseline = watched.get(cell);
            if (baseline != null) {
                if (cell.get() != baseline) {
                    valid = false;
                }
                if (promotedFoldedCells == null) {
                    promotedFoldedCells = new LinkedHashSet<>();
                }
                promotedFoldedCells.add(cell);
            }
        }

        private void promoteAndVerifyLookupNames(Set<WatchedLookup> lookups, Set<FullTableName> sysBaseNames,
                FullTableName normalized, FullTableName folded, CatalogFoldPolicy canonicalPolicy) {
            if (lookups == null) {
                return;
            }
            for (WatchedLookup lookup : lookups) {
                if (invalidCatalogModes != null && invalidCatalogModes.contains(lookup.normalized.catalog)) {
                    valid = false;
                }
                if (!lookup.normalized.equals(normalized)) {
                    boolean lookupUsesFolded = (normalized != null
                            && Objects.equals(lookup.normalized.catalog, normalized.catalog))
                            ? canonicalPolicy.usesFoldedLookup()
                            : resolveCatalogFoldPolicy(lookup.normalized.catalog).usesFoldedLookup();
                    boolean liveAliasMatch = folded != null
                            && lookupUsesFolded
                            && folded.equals(lookup.folded);
                    if (liveAliasMatch) {
                        // In-flight invalidations through a live equalsIgnoreCase alias (e.g.
                        // `ı` -> `I`, `ς` -> `Σ`, `İtems` -> `items`) are already tracked by
                        // watchedTableFoldedCells / promotedFoldedCells until clearWatched().
                        // Do not retain the alias in permanent dependencies so refreshing another
                        // session's distinct canonical object (`ı`) never evicts canonical `I`.
                        continue;
                    }
                    boolean sysBaseMatch = folded != null
                            && sysBaseNames != null && sysBaseNames.contains(folded);
                    if (sysBaseMatch && normalized != null) {
                        // Keep protection against literal-table creation/renames (`t$snapshots`)
                        // scoped to the resolved canonical database so a live lookup database
                        // alias (`ı` for canonical `i`) is never promoted permanently.
                        promote(names.get(new FullTableName(
                                normalized.catalog, normalized.db, lookup.normalized.table),
                                ignored -> new AtomicLong()));
                        continue;
                    }
                    // Always promote non-alias lookup scopes (e.g. concurrent rename/swap qualifiers)
                    // so later DDL/renames still hit.
                    promoteNormalizedNameScopes(lookup.normalized);
                    if (normalized != null) {
                        valid = false;
                    }
                }
            }
        }

        /** Promote a confirmed table dependency into {@code dependencies}, preserving its watched baseline. */
        public void addTable(long tableId, FullTableName name) {
            CatalogFoldPolicy policy = name != null ? resolveCatalogFoldPolicy(name.catalog) : null;
            if (name != null) {
                recordOrVerifyCatalogPolicy(name.catalog, policy);
                if (invalidCatalogModes != null && invalidCatalogModes.contains(name.catalog)) {
                    valid = false;
                }
            }
            FullTableName normalized = name != null ? normalizeName(name, policy.dbMode, policy.tableMode) : null;
            FullTableName folded = name != null ? foldLookupName(name, policy.dbMode, policy.tableMode) : null;
            if (tableId != -1L) {
                if (mismatchedWatchedTableIds != null && mismatchedWatchedTableIds.contains(tableId)) {
                    valid = false;
                }
                if (watchedTableFoldedCells != null) {
                    Set<AtomicLong> foldedCells = watchedTableFoldedCells.get(tableId);
                    if (foldedCells != null) {
                        for (AtomicLong cell : foldedCells) {
                            checkAndRecordPromotedFoldedCell(cell);
                        }
                    }
                }
                promote(tableIds.get(tableId, ignored -> new AtomicLong()));
                if (watchedLookupNames != null) {
                    promoteAndVerifyLookupNames(watchedLookupNames.get(tableId),
                            watchedSysBaseNames != null ? watchedSysBaseNames.get(tableId) : null,
                            normalized, folded, policy);
                }
            } else if (keylessWatchedLookupNames != null) {
                if (normalized == null || !keylessWatchedLookupNames.containsKey(normalized)) {
                    // Canonical name changed between watchTable(-1L, ...) and addTable(-1L, ...).
                    valid = false;
                } else {
                    if (keylessWatchedFoldedCells != null) {
                        Set<AtomicLong> foldedCells = keylessWatchedFoldedCells.get(normalized);
                        if (foldedCells != null) {
                            for (AtomicLong cell : foldedCells) {
                                checkAndRecordPromotedFoldedCell(cell);
                            }
                        }
                    }
                    promoteAndVerifyLookupNames(keylessWatchedLookupNames.get(normalized),
                            keylessWatchedSysBaseNames != null ? keylessWatchedSysBaseNames.get(normalized) : null,
                            normalized, folded, policy);
                }
            } else if (folded != null && policy.usesFoldedLookup()) {
                checkAndRecordPromotedFoldedCell(canonicalFoldedNames.getIfPresent(folded));
                checkAndRecordPromotedFoldedCell(
                        canonicalFoldedNames.getIfPresent(new FullTableName(folded.catalog, folded.db, null)));
                checkAndRecordPromotedFoldedCell(
                        canonicalFoldedNames.getIfPresent(new FullTableName(folded.catalog, null, null)));
                checkAndRecordPromotedFoldedCell(unresolvedFoldedNames.getIfPresent(folded));
                checkAndRecordPromotedFoldedCell(
                        unresolvedFoldedNames.getIfPresent(new FullTableName(folded.catalog, folded.db, null)));
                checkAndRecordPromotedFoldedCell(
                        unresolvedFoldedNames.getIfPresent(new FullTableName(folded.catalog, null, null)));
            }
            promoteNormalizedNameScopes(normalized);
        }

        /** Release temporary pre-resolution watches before retaining this snapshot in the SQL cache. */
        public void clearWatched() {
            if (promotedFoldedCells != null && watched != null) {
                for (AtomicLong cell : promotedFoldedCells) {
                    Long baseline = watched.get(cell);
                    if (baseline != null && cell.get() != baseline) {
                        valid = false;
                    }
                }
            }
            watched = null;
            watchedLookupNames = null;
            watchedSysBaseNames = null;
            keylessWatchedLookupNames = null;
            keylessWatchedSysBaseNames = null;
            keylessWatchedFoldedCells = null;
            watchedCatalogModes = null;
            coldCatalogFingerprints = null;
            invalidCatalogModes = null;
            watchedTableFoldedCells = null;
            promotedFoldedCells = null;
            mismatchedWatchedTableIds = null;
        }

        boolean hasWatched() {
            return watched != null || watchedLookupNames != null || watchedSysBaseNames != null
                    || keylessWatchedLookupNames != null || keylessWatchedSysBaseNames != null
                    || keylessWatchedFoldedCells != null || watchedCatalogModes != null
                    || coldCatalogFingerprints != null || invalidCatalogModes != null
                    || watchedTableFoldedCells != null || promotedFoldedCells != null
                    || mismatchedWatchedTableIds != null;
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

        /** Record the first observed revision, before consulting the corresponding metadata. */
        public void capture(AtomicLong version) {
            dependencies.putIfAbsent(version, version.get());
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
