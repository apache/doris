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
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.CatalogProperty;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.iceberg.IcebergRestExternalCatalog;
import org.apache.doris.nereids.SqlCacheContext.FullTableName;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class SqlCacheMetadataVersionsTest {
    private final SqlCacheMetadataVersions versions = new SqlCacheMetadataVersions();
    private final FullTableName table = new FullTableName("catalog", "db", "table");

    private SqlCacheMetadataVersions.Snapshot snapshot(long id, FullTableName name) {
        SqlCacheMetadataVersions.Snapshot snapshot = versions.snapshot();
        snapshot.addTable(id, name);
        return snapshot;
    }

    @ParameterizedTest
    @CsvSource({"id", "name", "database", "catalog", "all"})
    void affectedDependenciesChange(String scope) {
        SqlCacheMetadataVersions.Snapshot affected = snapshot(1L, table);
        SqlCacheMetadataVersions.Snapshot other = snapshot(2L, new FullTableName("other", "db", "table"));
        switch (scope) {
            case "id":
                versions.invalidateTable(1L, null);
                break;
            case "name":
                versions.invalidateTable(-1L, table);
                break;
            case "database":
                versions.invalidateNamespace("catalog", "db");
                break;
            case "catalog":
                versions.invalidateNamespace("catalog", null);
                break;
            case "all":
                versions.invalidateAll();
                break;
            default:
                throw new AssertionError(scope);
        }
        Assertions.assertFalse(affected.isCurrent());
        Assertions.assertEquals(!scope.equals("all"), other.isCurrent());
        Assertions.assertTrue(snapshot(1L, table).isCurrent());
    }

    @Test
    void tableChangePreservesOtherTablesInTheSameNamespace() {
        SqlCacheMetadataVersions.Snapshot target = snapshot(1L, table);
        SqlCacheMetadataVersions.Snapshot other = snapshot(2L, new FullTableName("catalog", "db", "other"));
        versions.invalidateTable(1L, table);
        Assertions.assertFalse(target.isCurrent());
        Assertions.assertTrue(other.isCurrent());
    }

    @Test
    void dependencyRecordedAfterRefreshCannotAdoptANewRevision() {
        SqlCacheMetadataVersions.Snapshot oldQuery = versions.snapshot();
        oldQuery.watchTableName(table);
        versions.invalidateNamespace("catalog", "db");
        oldQuery.addTable(1L, table);
        oldQuery.clearWatched();
        Assertions.assertFalse(oldQuery.isCurrent());
        Assertions.assertTrue(snapshot(1L, table).isCurrent());
    }

    @Test
    void recordingTheSameTableAgainCannotReviveAnOldDependency() {
        SqlCacheMetadataVersions.Snapshot oldQuery = snapshot(1L, table);
        versions.invalidateTable(1L, table);
        oldQuery.addTable(1L, table);
        Assertions.assertFalse(oldQuery.isCurrent());
    }

    @Test
    void globalInvalidationIncludesQueriesWithoutTables() {
        SqlCacheMetadataVersions.Snapshot constant = versions.snapshot();
        versions.invalidateAll();
        Assertions.assertFalse(constant.isCurrent());
        Assertions.assertTrue(versions.snapshot().isCurrent());
    }

    @Test
    void unrelatedTableChangeBeforeAddTableDoesNotInvalidateSnapshot() {
        SqlCacheMetadataVersions.Snapshot query = versions.snapshot();
        query.watchTable(1L, table);
        // Unrelated table in another db, another table in the same db, and even tableId=4097
        // (which would collide in a 4096-stripe table) must never affect this snapshot.
        versions.invalidateTable(999L, new FullTableName("catalog", "other_db", "unrelated"));
        versions.invalidateTable(4097L, new FullTableName("catalog", "db", "same_db_other"));
        versions.invalidateNamespace("catalog", "other_db");
        versions.invalidateNamespace("other_catalog", null);
        query.addTable(1L, table);
        query.clearWatched();
        Assertions.assertTrue(query.isCurrent());
    }

    @Test
    void unrelatedTableChangeBeforeLateDependencyAddDoesNotInvalidateSnapshot() {
        FullTableName mtmv = new FullTableName("catalog", "db", "mtmv1");
        SqlCacheMetadataVersions.Snapshot query = versions.snapshot();
        query.watchTable(1L, table);
        query.watchTable(2L, mtmv);
        query.addTable(1L, table);
        Assertions.assertTrue(query.isCurrent());
        versions.invalidateTable(999L, new FullTableName("catalog", "other_db", "unrelated"));
        versions.invalidateTable(4098L, new FullTableName("catalog", "db", "other_table"));
        query.addTable(2L, mtmv);
        query.clearWatched();
        Assertions.assertTrue(query.isCurrent());
    }

    @Test
    void unselectedWatchedCandidateMtmvChangeDoesNotInvalidateSnapshot() {
        FullTableName selectedMv = new FullTableName("catalog", "db", "mv_selected");
        FullTableName unusedMv = new FullTableName("catalog", "db", "mv_unused");
        SqlCacheMetadataVersions.Snapshot query = versions.snapshot();
        query.watchTable(1L, table);
        query.watchTable(10L, selectedMv);
        query.watchTable(11L, unusedMv);

        // Unselected candidate MV changes during query execution.
        versions.invalidateTable(11L, unusedMv);

        query.addTable(1L, table);
        query.addTable(10L, selectedMv);
        query.clearWatched();
        Assertions.assertTrue(query.isCurrent());

        // Subsequent changes to the unselected MV still do not affect the cached query.
        versions.invalidateTable(11L, unusedMv);
        Assertions.assertTrue(query.isCurrent());

        // Changes to the actually selected MV still invalidate the cached query.
        versions.invalidateTable(10L, selectedMv);
        Assertions.assertFalse(query.isCurrent());
    }

    @Test
    void selectedWatchedMtmvInvalidatedBeforeLateAddTableInvalidatesSnapshot() {
        FullTableName selectedMv = new FullTableName("catalog", "db", "mv_selected");
        SqlCacheMetadataVersions.Snapshot query = versions.snapshot();
        query.watchTable(1L, table);
        query.watchTable(10L, selectedMv);
        query.addTable(1L, table);

        // Selected MV changes while the query is executing on BE, before addScanTable -> addUsedTable.
        versions.invalidateTable(10L, selectedMv);

        query.addTable(10L, selectedMv);
        query.clearWatched();
        Assertions.assertFalse(query.isCurrent());
    }

    @ParameterizedTest
    @CsvSource({"id", "name", "database", "catalog"})
    void matchingScopeChangeAfterWatchStillInvalidatesSnapshot(String scope) {
        SqlCacheMetadataVersions.Snapshot oldQuery = versions.snapshot();
        oldQuery.watchTable(1L, table);
        switch (scope) {
            case "id":
                versions.invalidateTable(1L, null);
                break;
            case "name":
                versions.invalidateTable(-1L, table);
                break;
            case "database":
                versions.invalidateNamespace("catalog", "db");
                break;
            case "catalog":
                versions.invalidateNamespace("catalog", null);
                break;
            default:
                throw new AssertionError(scope);
        }
        oldQuery.addTable(1L, table);
        oldQuery.clearWatched();
        Assertions.assertFalse(oldQuery.isCurrent());
        Assertions.assertTrue(snapshot(1L, table).isCurrent());
    }

    @Test
    void concurrentTableSwapOrRenameBetweenLookupAndWatchRejectsPublication() {
        FullTableName nameA = new FullTableName("catalog", "db", "a");
        FullTableName nameB = new FullTableName("catalog", "db", "b");

        // Query starts resolving `a`: pre-resolution watch registers `a` before RelationUtil.getTable().
        SqlCacheMetadataVersions.Snapshot query = versions.snapshot();
        query.watchTableName(nameA);

        // Concurrent table swap (ALTER TABLE a REPLACE WITH TABLE b) or follower rename replay moves
        // tableId=100 from `a` to `b` before watchTable() runs, invalidating `a` and both IDs.
        versions.invalidateTable(100L, nameA);
        versions.invalidateTable(200L, nameB);

        // Resumed query sees the post-swap canonical name `b` on tableId=100, while still carrying
        // the original lookup name `a`.
        query.watchTable(100L, nameB, nameA);
        // Binding promotes only tableId=100 and its post-swap name `b`; the associated lookup name `a`
        // must also be promoted with its pre-swap baseline so clearWatched() does not discard it.
        query.addTable(100L, nameB);
        query.clearWatched();
        Assertions.assertFalse(query.isCurrent());

        // Control: without a concurrent swap/rename, lookup name `a` matching canonical name `a` stays current.
        SqlCacheMetadataVersions.Snapshot healthy = versions.snapshot();
        healthy.watchTableName(nameA);
        healthy.watchTable(100L, nameA, nameA);
        healthy.addTable(100L, nameA);
        healthy.clearWatched();
        Assertions.assertTrue(healthy.isCurrent());
    }

    @Test
    void leaderRenameNotifyingOnlyNewNameBetweenLookupAndWatchRejectsPublication() {
        FullTableName oldName = new FullTableName("catalog", "db", "a");
        FullTableName newName = new FullTableName("catalog", "db", "b");

        SqlCacheMetadataVersions.Snapshot query = versions.snapshot();
        query.watchTableName(oldName);

        // Leader OLAP rename notifies with tableId and the *new* name `b`, leaving `a` untouched.
        versions.invalidateTable(100L, newName);

        // Resumed query observes canonical name `b` for lookup name `a` -> must reject publication.
        query.watchTable(100L, newName, oldName);
        query.addTable(100L, newName);
        query.clearWatched();
        Assertions.assertFalse(query.isCurrent());
    }

    @Test
    void caseSensitiveModeIsolatesDistinctCaseOnlyTableNames() {
        SqlCacheMetadataVersions caseSensitive = new SqlCacheMetadataVersions(catalog -> false);
        FullTableName upper = new FullTableName("catalog", "db", "Sales");
        FullTableName lower = new FullTableName("catalog", "db", "sales");

        SqlCacheMetadataVersions.Snapshot query = caseSensitive.snapshot();
        query.watchTableName(upper);

        // Concurrent DDL on distinct table `sales` must not reject or invalidate `Sales`.
        caseSensitive.invalidateTable(2L, lower);

        query.watchTable(1L, upper, upper);
        query.addTable(1L, upper);
        query.clearWatched();
        Assertions.assertTrue(query.isCurrent());

        caseSensitive.invalidateTable(2L, lower);
        Assertions.assertTrue(query.isCurrent());

        // DDL on `Sales` itself still invalidates.
        caseSensitive.invalidateTable(-1L, upper);
        Assertions.assertFalse(query.isCurrent());
    }

    @Test
    void caseInsensitiveModeMatchesDifferentSpellingsOnSwapAndInvalidation() {
        SqlCacheMetadataVersions caseInsensitive = new SqlCacheMetadataVersions(catalog -> true);
        FullTableName requested = new FullTableName("catalog", "db", "SALES");
        FullTableName stored = new FullTableName("catalog", "db", "Sales");
        FullTableName swapped = new FullTableName("catalog", "db", "Other");

        // Normal lookup with different spelling stays current and is invalidated by stored spelling.
        SqlCacheMetadataVersions.Snapshot healthy = caseInsensitive.snapshot();
        healthy.watchTableName(requested);
        healthy.watchTable(1L, stored, requested);
        healthy.addTable(1L, stored);
        healthy.clearWatched();
        Assertions.assertTrue(healthy.isCurrent());
        caseInsensitive.invalidateTable(-1L, new FullTableName("catalog", "db", "sales"));
        Assertions.assertFalse(healthy.isCurrent());

        // Concurrent swap under lower_case_table_names=2 rejects publication.
        SqlCacheMetadataVersions.Snapshot swappedQuery = caseInsensitive.snapshot();
        swappedQuery.watchTableName(requested);
        caseInsensitive.invalidateTable(1L, stored);
        swappedQuery.watchTable(1L, swapped, requested);
        swappedQuery.addTable(1L, swapped);
        swappedQuery.clearWatched();
        Assertions.assertFalse(swappedQuery.isCurrent());
    }

    @Test
    public void testCaseInsensitiveDatabaseNamesNormalizeTableAndNamespaceScopes() {
        SqlCacheMetadataVersions dbCaseInsensitive = new SqlCacheMetadataVersions(
                catalog -> "hms".equals(catalog),
                ignored -> false);
        FullTableName requested = new FullTableName("hms", "salesdb", "orders");
        FullTableName stored = new FullTableName("hms", "SalesDB", "orders");

        SqlCacheMetadataVersions.Snapshot validQuery = dbCaseInsensitive.snapshot();
        validQuery.watchTableName(requested);
        validQuery.watchTable(1L, stored, requested);
        validQuery.addTable(1L, stored);
        validQuery.clearWatched();
        Assertions.assertTrue(validQuery.isCurrent());

        dbCaseInsensitive.invalidateNamespace("hms", "SALESDB");
        Assertions.assertFalse(validQuery.isCurrent());

        // Case-sensitive catalogs must still keep distinct database spellings isolated.
        SqlCacheMetadataVersions.Snapshot internalQuery = dbCaseInsensitive.snapshot();
        FullTableName internalUpper = new FullTableName("internal", "SalesDB", "orders");
        FullTableName internalLower = new FullTableName("internal", "salesdb", "orders");
        internalQuery.watchTableName(internalUpper);
        internalQuery.watchTable(2L, internalUpper, internalUpper);
        internalQuery.addTable(2L, internalUpper);
        internalQuery.clearWatched();

        dbCaseInsensitive.invalidateNamespace("internal", "salesdb");
        dbCaseInsensitive.invalidateTable(3L, internalLower);
        Assertions.assertTrue(internalQuery.isCurrent());
    }

    @Test
    public void testLeaderRenameBetweenNameSampleAndWatchInvalidatesViaOldName() {
        SqlCacheMetadataVersions versions = new SqlCacheMetadataVersions();
        FullTableName oldName = new FullTableName("internal", "db", "a");
        FullTableName newName = new FullTableName("internal", "db", "b");

        SqlCacheMetadataVersions.Snapshot snapshot = versions.snapshot();
        snapshot.watchTableName(oldName);
        // Simulate leader Env.renameTable calling onTableChanged(table, oldTableName) after the
        // query sampled table.getName() == "a" but before watchTable() records tableId.
        versions.invalidateTable(1L, oldName);
        snapshot.watchTable(1L, oldName, oldName);
        snapshot.addTable(1L, newName);
        snapshot.clearWatched();

        Assertions.assertFalse(snapshot.isCurrent());
    }

    @Test
    public void testUnselectedCandidateRenameMismatchDoesNotPoisonQuery() {
        SqlCacheMetadataVersions versions = new SqlCacheMetadataVersions();
        FullTableName baseTable = new FullTableName("internal", "db", "base");
        FullTableName mtmvLookup = new FullTableName("internal", "db", "mv_old");
        FullTableName mtmvRenamed = new FullTableName("internal", "db", "mv_new");

        SqlCacheMetadataVersions.Snapshot snapshot = versions.snapshot();
        snapshot.watchTableName(baseTable);
        snapshot.watchTable(1L, baseTable, baseTable);
        snapshot.watchTable(2L, mtmvRenamed, mtmvLookup);

        // Only base table is promoted; unselected renamed candidate is discarded in clearWatched().
        snapshot.addTable(1L, baseTable);
        snapshot.clearWatched();
        Assertions.assertTrue(snapshot.isCurrent());

        // If the renamed candidate IS promoted, the snapshot must be rejected.
        SqlCacheMetadataVersions.Snapshot selectedSnapshot = versions.snapshot();
        selectedSnapshot.watchTable(2L, mtmvRenamed, mtmvLookup);
        selectedSnapshot.addTable(2L, mtmvRenamed);
        selectedSnapshot.clearWatched();
        Assertions.assertFalse(selectedSnapshot.isCurrent());
    }

    @Test
    public void testTemporarilyUnavailableDatabasePreservesLookupWatchAndRejectsPublication() {
        SqlCacheMetadataVersions versions = new SqlCacheMetadataVersions();
        FullTableName oldLookup = new FullTableName("internal", "db_a", "t");
        FullTableName recoveredName = new FullTableName("internal", "db_b", "t");

        SqlCacheMetadataVersions.Snapshot snapshot = versions.snapshot();
        snapshot.watchTableName(oldLookup);
        // DROP DATABASE db_a / follower replayRenameDatabase invalidates db_a while making
        // tableIf.getDatabase() temporarily null when watchTable() runs.
        versions.invalidateNamespace("internal", "db_a");
        snapshot.watchTable(1L, null, oldLookup);
        // RECOVER DATABASE db_a AS db_b (or rename completion) re-registers the same tableId
        // under db_b before binding calls addTable().
        snapshot.addTable(1L, recoveredName);
        snapshot.clearWatched();

        Assertions.assertFalse(snapshot.isCurrent());
        Assertions.assertFalse(snapshot.hasWatched());
    }

    @Test
    public void testSysTableFallbackAllowsAdmissionWhileLiteralDollarTableRenameInvalidates() {
        SqlCacheMetadataVersions versions = new SqlCacheMetadataVersions();
        FullTableName sysLookup = new FullTableName("ice", "db", "t$snapshots");
        FullTableName baseTable = new FullTableName("ice", "db", "t");

        // Case 1: valid system-table lookup (`t$snapshots` -> base table `t`) without concurrent DDL.
        SqlCacheMetadataVersions.Snapshot sysQuery = versions.snapshot();
        sysQuery.watchTableName(sysLookup);
        sysQuery.watchTableName(baseTable);
        sysQuery.watchTable(1L, baseTable, sysLookup, baseTable);
        sysQuery.addTable(1L, baseTable);
        sysQuery.clearWatched();
        Assertions.assertTrue(sysQuery.isCurrent());
        Assertions.assertFalse(sysQuery.hasWatched());

        // Case 2: literal OLAP table named `t$snapshots` renamed to `t` between lookup and watchTable.
        SqlCacheMetadataVersions.Snapshot renamedLiteral = versions.snapshot();
        renamedLiteral.watchTableName(sysLookup);
        renamedLiteral.watchTableName(baseTable);
        versions.invalidateTable(2L, sysLookup);
        renamedLiteral.watchTable(2L, baseTable, sysLookup, baseTable);
        renamedLiteral.addTable(2L, baseTable);
        renamedLiteral.clearWatched();
        Assertions.assertFalse(renamedLiteral.isCurrent());
    }

    @Test
    public void testCaseInsensitiveUnicodeEquivalenceMatchesResolvers() {
        // 1. Live external session resolver (mode 2 / equalsIgnoreCase): `ς`/`Σ` and `ıtems`/`Items`
        //    fold onto the same cell so pre-watch, watchTable, and invalidation always agree.
        SqlCacheMetadataVersions liveExternal = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE);
        FullTableName requested = new FullTableName("ice", "ς", "ıtems");
        FullTableName stored = new FullTableName("ice", "Σ", "Items");
        SqlCacheMetadataVersions.Snapshot snapshot = liveExternal.snapshot();
        snapshot.watchTableName(requested);
        snapshot.watchTable(1L, stored, requested);
        snapshot.addTable(1L, stored);
        snapshot.clearWatched();
        Assertions.assertTrue(snapshot.isCurrent());

        liveExternal.invalidateTable(-1L, stored);
        Assertions.assertFalse(snapshot.isCurrent());

        // 2. Cached external catalog (Locale.ROOT): distinct mode-2 table `ı` must not invalidate `I`.
        SqlCacheMetadataVersions cachedExternal = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.ROOT_LOCALE,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.ROOT_LOCALE);
        FullTableName externalI = new FullTableName("ice", "db", "I");
        FullTableName externalDotlessI = new FullTableName("ice", "db", "ı");
        SqlCacheMetadataVersions.Snapshot externalQuery = cachedExternal.snapshot();
        externalQuery.watchTableName(externalI);
        externalQuery.watchTable(2L, externalI, externalI);
        externalQuery.addTable(2L, externalI);
        externalQuery.clearWatched();
        cachedExternal.invalidateTable(-1L, externalDotlessI);
        Assertions.assertTrue(externalQuery.isCurrent());

        // 3. Internal / mode-1 default-locale resolver: expanding (`İtems` -> `i` + U+0307 + `tems`),
        //    supplementary-plane (`𐐀tems` vs `𐐨tems`), and Turkish `I` + U+0307 -> `i`.
        SqlCacheMetadataVersions defaultLocale = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.DEFAULT_LOCALE,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.DEFAULT_LOCALE);
        FullTableName expandingRequested = new FullTableName("internal", "db", "İtems");
        FullTableName expandingStored = new FullTableName("internal", "db", "İtems".toLowerCase());
        SqlCacheMetadataVersions.Snapshot expandingQuery = defaultLocale.snapshot();
        expandingQuery.watchTableName(expandingRequested);
        expandingQuery.watchTable(3L, expandingStored, expandingRequested);
        expandingQuery.addTable(3L, expandingStored);
        expandingQuery.clearWatched();
        Assertions.assertTrue(expandingQuery.isCurrent());

        FullTableName supplementaryRequested = new FullTableName("internal", "db", "𐐨tems");
        FullTableName supplementaryStored = new FullTableName("internal", "db", "𐐀tems");
        SqlCacheMetadataVersions.Snapshot supplementaryQuery = defaultLocale.snapshot();
        supplementaryQuery.watchTableName(supplementaryRequested);
        supplementaryQuery.watchTable(4L, supplementaryStored, supplementaryRequested);
        supplementaryQuery.addTable(4L, supplementaryStored);
        supplementaryQuery.clearWatched();
        Assertions.assertTrue(supplementaryQuery.isCurrent());

        Locale originalLocale = Locale.getDefault();
        try {
            Locale.setDefault(new Locale("tr", "TR"));
            String combiningDot = String.valueOf((char) 0x0307);
            FullTableName requestedTurkish = new FullTableName("ice", "I" + combiningDot + "tems", "I" + combiningDot);
            FullTableName storedTurkish = new FullTableName("ice", "items", "i");
            SqlCacheMetadataVersions.Snapshot turkishSnapshot = defaultLocale.snapshot();
            turkishSnapshot.watchTableName(requestedTurkish);
            turkishSnapshot.watchTable(5L, storedTurkish, requestedTurkish);
            turkishSnapshot.addTable(5L, storedTurkish);
            turkishSnapshot.clearWatched();
            Assertions.assertTrue(turkishSnapshot.isCurrent());

            defaultLocale.invalidateTable(-1L, storedTurkish);
            Assertions.assertFalse(turkishSnapshot.isCurrent());
        } finally {
            Locale.setDefault(originalLocale);
        }
    }

    @Test
    public void testLiveExternalResolverRefreshBetweenPreWatchAndWatchResolvedInvalidates() {
        SqlCacheMetadataVersions liveExternal = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE);
        FullTableName requested = new FullTableName("ice", "ς", "orders");
        FullTableName stored = new FullTableName("ice", "Σ", "orders");

        // REFRESH DATABASE Σ between watchTableName(ς) and watchTable(Σ) must invalidate the
        // pre-watched cell so the query cannot publish stale data into the SQL cache.
        SqlCacheMetadataVersions.Snapshot raced = liveExternal.snapshot();
        raced.watchTableName(requested);
        liveExternal.invalidateNamespace("ice", "Σ");
        raced.watchTable(1L, stored, requested);
        raced.addTable(1L, stored);
        raced.clearWatched();
        Assertions.assertFalse(raced.isCurrent());

        // Control: without a concurrent refresh in that window, admission succeeds and a later
        // REFRESH DATABASE Σ still invalidates the cached entry.
        SqlCacheMetadataVersions.Snapshot healthy = liveExternal.snapshot();
        healthy.watchTableName(requested);
        healthy.watchTable(1L, stored, requested);
        healthy.addTable(1L, stored);
        healthy.clearWatched();
        Assertions.assertTrue(healthy.isCurrent());

        liveExternal.invalidateNamespace("ice", "Σ");
        Assertions.assertFalse(healthy.isCurrent());
    }

    @Test
    public void testCanonicalIdentityChangeBetweenWatchAndAddTableRejectsPublication() {
        FullTableName oldLookup = new FullTableName("internal", "old_db", "t");
        FullTableName renamedDbAndTable = new FullTableName("internal", "new_db", "u");
        FullTableName renamedDbOnly = new FullTableName("internal", "new_db", "t");

        // Case 1: ALTER DATABASE old_db RENAME new_db + ALTER TABLE new_db.t RENAME u both
        // complete after name sampling and before watchTable(id), without advancing old_db.
        SqlCacheMetadataVersions.Snapshot dbAndTableRenamed = versions.snapshot();
        dbAndTableRenamed.watchTableName(oldLookup);
        versions.invalidateTable(1L, renamedDbOnly);
        dbAndTableRenamed.watchTable(1L, oldLookup, oldLookup);
        dbAndTableRenamed.addTable(1L, renamedDbAndTable);
        dbAndTableRenamed.clearWatched();
        Assertions.assertFalse(dbAndTableRenamed.isCurrent());
        Assertions.assertFalse(dbAndTableRenamed.hasWatched());

        // Case 2: Leader ALTER DATABASE old_db RENAME new_db alone changes the canonical db
        // between watchTable() and addTable().
        SqlCacheMetadataVersions.Snapshot dbOnlyRenamed = versions.snapshot();
        dbOnlyRenamed.watchTableName(oldLookup);
        dbOnlyRenamed.watchTable(2L, oldLookup, oldLookup);
        dbOnlyRenamed.addTable(2L, renamedDbOnly);
        dbOnlyRenamed.clearWatched();
        Assertions.assertFalse(dbOnlyRenamed.isCurrent());
        Assertions.assertFalse(dbOnlyRenamed.hasWatched());
    }

    @Test
    public void testColdCatalogCaseFoldModeSwitchBetweenWatchAndResolveRejectsPublication() {
        SqlCacheMetadataVersions.CaseFoldMode[] mode = {SqlCacheMetadataVersions.CaseFoldMode.ROOT_LOCALE};
        SqlCacheMetadataVersions dynamicVersions = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> mode[0],
                catalog -> mode[0]);
        FullTableName requested = new FullTableName("ice", "ς", "orders");
        FullTableName stored = new FullTableName("ice", "Σ", "orders");

        // Pre-watch runs before cold connector initialization (ROOT_LOCALE).
        SqlCacheMetadataVersions.Snapshot coldQuery = dynamicVersions.snapshot();
        coldQuery.watchTableName(requested);
        // Connector initializes and switches catalog lookup mode to EQUALS_IGNORE_CASE.
        mode[0] = SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE;
        dynamicVersions.invalidateNamespace("ice", "Σ");
        coldQuery.watchTable(1L, stored, requested);
        coldQuery.addTable(1L, stored);
        coldQuery.clearWatched();
        Assertions.assertFalse(coldQuery.isCurrent());
        Assertions.assertFalse(coldQuery.hasWatched());
    }

    @Test
    public void testLiveExternalDistinctCanonicalObjectsStayIsolatedAfterPublication() {
        SqlCacheMetadataVersions liveExternal = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE);

        // 1. Database-level isolation: distinct canonical namespaces `I` and `ı` must not evict each other.
        FullTableName dbI = new FullTableName("ice", "I", "orders");
        SqlCacheMetadataVersions.Snapshot warmedDbI = liveExternal.snapshot();
        warmedDbI.watchTableName(dbI);
        warmedDbI.watchTable(1L, dbI, dbI);
        warmedDbI.addTable(1L, dbI);
        warmedDbI.clearWatched();
        Assertions.assertTrue(warmedDbI.isCurrent());

        liveExternal.invalidateNamespace("ice", "ı");
        Assertions.assertTrue(warmedDbI.isCurrent());

        liveExternal.invalidateNamespace("ice", "I");
        Assertions.assertFalse(warmedDbI.isCurrent());

        // 2. Table-level isolation: distinct canonical tables `I` and `ı` must not evict each other.
        FullTableName tableI = new FullTableName("ice", "db", "I");
        FullTableName tableDotlessI = new FullTableName("ice", "db", "ı");
        SqlCacheMetadataVersions.Snapshot warmedTableI = liveExternal.snapshot();
        warmedTableI.watchTableName(tableI);
        warmedTableI.watchTable(2L, tableI, tableI);
        warmedTableI.addTable(2L, tableI);
        warmedTableI.clearWatched();
        Assertions.assertTrue(warmedTableI.isCurrent());

        liveExternal.invalidateTable(-1L, tableDotlessI);
        Assertions.assertTrue(warmedTableI.isCurrent());

        liveExternal.invalidateTable(-1L, tableI);
        Assertions.assertFalse(warmedTableI.isCurrent());

        // 3. Alias-warmed isolation: Session A sees only canonical `i` (or table `I`) and warms it
        //    through alias `ı` (U+0131). After clearWatched(), refreshing another session's canonical
        //    `ı` must not evict Session A's warmed entry for canonical `i` / `I`.
        FullTableName dbDotlessI = new FullTableName("ice", "ı", "orders");
        FullTableName dbLowerI = new FullTableName("ice", "i", "orders");
        SqlCacheMetadataVersions.Snapshot warmedDbViaAlias = liveExternal.snapshot();
        warmedDbViaAlias.watchTableName(dbDotlessI);
        warmedDbViaAlias.watchTable(3L, dbLowerI, dbDotlessI);
        warmedDbViaAlias.addTable(3L, dbLowerI);
        warmedDbViaAlias.clearWatched();
        Assertions.assertTrue(warmedDbViaAlias.isCurrent());
        liveExternal.invalidateNamespace("ice", "ı");
        Assertions.assertTrue(warmedDbViaAlias.isCurrent());
        liveExternal.invalidateNamespace("ice", "i");
        Assertions.assertFalse(warmedDbViaAlias.isCurrent());

        SqlCacheMetadataVersions.Snapshot warmedTableViaAlias = liveExternal.snapshot();
        warmedTableViaAlias.watchTableName(tableDotlessI);
        warmedTableViaAlias.watchTable(4L, tableI, tableDotlessI);
        warmedTableViaAlias.addTable(4L, tableI);
        warmedTableViaAlias.clearWatched();
        Assertions.assertTrue(warmedTableViaAlias.isCurrent());
        liveExternal.invalidateTable(-1L, tableDotlessI);
        Assertions.assertTrue(warmedTableViaAlias.isCurrent());
        liveExternal.invalidateTable(-1L, tableI);
        Assertions.assertFalse(warmedTableViaAlias.isCurrent());
    }

    @Test
    public void testLiveExternalFoldedRefreshBetweenAddTableAndClearWatchedRejectsPublication() {
        SqlCacheMetadataVersions liveExternal = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE);

        // 1. Unresolved name-only refresh (`tableId == -1L`) on `ı` (U+0131) conservatively fences
        //    an in-flight exact lookup `i` -> `I` before clearWatched(), while resolved canonical
        //    DDL/refresh (`tableId != -1L`) on distinct canonical `ı` preserves `I`.
        FullTableName requestedTable = new FullTableName("ice", "db", "i");
        FullTableName resolvedTable = new FullTableName("ice", "db", "I");
        FullTableName dotlessTable = new FullTableName("ice", "db", "ı");
        SqlCacheMetadataVersions.Snapshot unresolvedTableRefresh = liveExternal.snapshot();
        unresolvedTableRefresh.watchTableName(requestedTable);
        unresolvedTableRefresh.watchTable(1L, resolvedTable, requestedTable);
        unresolvedTableRefresh.addTable(1L, resolvedTable);
        liveExternal.invalidateTable(-1L, dotlessTable);
        Assertions.assertTrue(unresolvedTableRefresh.isCurrent());
        unresolvedTableRefresh.clearWatched();
        Assertions.assertFalse(unresolvedTableRefresh.isCurrent());
        Assertions.assertFalse(unresolvedTableRefresh.hasWatched());

        SqlCacheMetadataVersions.Snapshot canonicalOtherTable = liveExternal.snapshot();
        canonicalOtherTable.watchTableName(requestedTable);
        canonicalOtherTable.watchTable(1L, resolvedTable, requestedTable);
        liveExternal.invalidateTable(99L, dotlessTable);
        canonicalOtherTable.addTable(1L, resolvedTable);
        canonicalOtherTable.clearWatched();
        Assertions.assertTrue(canonicalOtherTable.isCurrent(),
                "resolved canonical refresh on distinct table `ı` must not reject exact fill for `I`");

        // 2. Database namespace level: distinct canonical namespace `ı` preserves exact `I.orders`,
        //    while alias `ς.orders` -> `Σ.orders` IS fenced by `Σ` refresh.
        FullTableName requestedDbI = new FullTableName("ice", "i", "orders");
        FullTableName resolvedDbI = new FullTableName("ice", "I", "orders");
        SqlCacheMetadataVersions.Snapshot exactDbFill = liveExternal.snapshot();
        exactDbFill.watchTableName(requestedDbI);
        exactDbFill.watchTable(2L, resolvedDbI, requestedDbI);
        liveExternal.invalidateTable(88L, new FullTableName("ice", "ı", "orders"));
        liveExternal.invalidateNamespace("ice", "ı");
        exactDbFill.addTable(2L, resolvedDbI);
        exactDbFill.clearWatched();
        Assertions.assertTrue(exactDbFill.isCurrent(),
                "refreshing distinct canonical namespace `ı` must preserve exact fill for `I.orders`");

        FullTableName requestedSigma = new FullTableName("ice", "ς", "orders");
        FullTableName storedSigma = new FullTableName("ice", "Σ", "orders");
        SqlCacheMetadataVersions.Snapshot aliasDbRefresh = liveExternal.snapshot();
        aliasDbRefresh.watchTableName(requestedSigma);
        aliasDbRefresh.watchTable(3L, storedSigma, requestedSigma);
        aliasDbRefresh.addTable(3L, storedSigma);
        liveExternal.invalidateNamespace("ice", "Σ");
        Assertions.assertFalse(aliasDbRefresh.isCurrent());
        aliasDbRefresh.clearWatched();
        Assertions.assertFalse(aliasDbRefresh.isCurrent());

        // Same protection when tableId is unavailable (-1L).
        SqlCacheMetadataVersions.Snapshot noIdRefresh = liveExternal.snapshot();
        noIdRefresh.watchTableName(requestedSigma);
        liveExternal.invalidateNamespace("ice", "Σ");
        noIdRefresh.addTable(-1L, storedSigma);
        noIdRefresh.clearWatched();
        Assertions.assertFalse(noIdRefresh.isCurrent());
        Assertions.assertFalse(noIdRefresh.hasWatched());
    }

    @Test
    public void testInternalLegacyClusterQualifierAndLiveRestLiteralTrailingColon() {
        // 1. Internal catalog strips any legacy `<cluster>:` prefix (`old_cluster:sales` -> `sales`).
        FullTableName legacyCluster = new FullTableName("internal", "old_cluster:sales", "orders");
        FullTableName canonicalInternal = new FullTableName("internal", "sales", "orders");
        SqlCacheMetadataVersions.Snapshot legacySnap = versions.snapshot();
        legacySnap.watchTableName(legacyCluster);
        legacySnap.watchTable(1L, canonicalInternal, legacyCluster);
        legacySnap.addTable(1L, canonicalInternal);
        legacySnap.clearWatched();
        Assertions.assertTrue(legacySnap.isCurrent(),
                "internal legacy cluster qualifier `old_cluster:sales` must match canonical `sales`");
        versions.invalidateNamespace("internal", "sales");
        Assertions.assertFalse(legacySnap.isCurrent());

        // 2. Real IcebergRestExternalCatalog with session=user preserves literal `default_cluster:`
        //    without throwing ArrayIndexOutOfBoundsException and resolves live mode-2 aliases (`ς` -> `Σ`).
        Map<String, String> delegatedProps = new HashMap<>();
        delegatedProps.put("type", "iceberg");
        delegatedProps.put("iceberg.catalog.type", "rest");
        delegatedProps.put("uri", "http://127.0.0.1:8181");
        delegatedProps.put("iceberg.rest.security.type", "oauth2");
        delegatedProps.put("iceberg.rest.session", "user");
        delegatedProps.put("lower_case_database_names", "2");
        delegatedProps.put("lower_case_table_names", "0");
        IcebergRestExternalCatalog liveRest = new IcebergRestExternalCatalog(
                100L, "ice", null, delegatedProps, "");

        Map<String, String> sharedProps = new HashMap<>();
        sharedProps.put("type", "iceberg");
        sharedProps.put("iceberg.catalog.type", "rest");
        sharedProps.put("uri", "http://127.0.0.1:8181");
        sharedProps.put("lower_case_database_names", "2");
        sharedProps.put("lower_case_table_names", "0");
        IcebergRestExternalCatalog sharedRest = new IcebergRestExternalCatalog(
                101L, "ice_shared", null, sharedProps, "");

        Assertions.assertTrue(liveRest.usesLiveCaseInsensitiveLookup());
        Assertions.assertFalse(sharedRest.usesLiveCaseInsensitiveLookup());

        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalog("ice")).thenReturn(liveRest);
        Mockito.when(catalogMgr.getCatalog("ice_shared")).thenReturn(sharedRest);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            SqlCacheMetadataVersions tracker = new SqlCacheMetadataVersions();

            // Literal trailing colon `default_cluster:` must not throw during EXPLAIN pre-watch.
            FullTableName literalColon = new FullTableName("ice", "default_cluster:", "orders");
            SqlCacheMetadataVersions.Snapshot colonSnap = tracker.snapshot();
            Assertions.assertDoesNotThrow(() -> colonSnap.watchTableName(literalColon));
            colonSnap.watchTable(10L, literalColon, literalColon);
            colonSnap.addTable(10L, literalColon);
            colonSnap.clearWatched();
            Assertions.assertTrue(colonSnap.isCurrent());
            tracker.invalidateNamespace("ice", "default_cluster:");
            Assertions.assertFalse(colonSnap.isCurrent());

            // Real delegated REST catalog admits live mode-2 alias `ς` -> `Σ` and catches refresh.
            FullTableName reqSigma = new FullTableName("ice", "ς", "orders");
            FullTableName canSigma = new FullTableName("ice", "Σ", "orders");
            SqlCacheMetadataVersions.Snapshot aliasAdmit = tracker.snapshot();
            aliasAdmit.watchTableName(reqSigma);
            aliasAdmit.watchTable(11L, canSigma, reqSigma);
            aliasAdmit.addTable(11L, canSigma);
            aliasAdmit.clearWatched();
            Assertions.assertTrue(aliasAdmit.isCurrent());
            tracker.invalidateNamespace("ice", "Σ");
            Assertions.assertFalse(aliasAdmit.isCurrent());

            SqlCacheMetadataVersions.Snapshot aliasRaced = tracker.snapshot();
            aliasRaced.watchTableName(reqSigma);
            tracker.invalidateNamespace("ice", "Σ");
            aliasRaced.watchTable(11L, canSigma, reqSigma);
            aliasRaced.addTable(11L, canSigma);
            aliasRaced.clearWatched();
            Assertions.assertFalse(aliasRaced.isCurrent());

            // Verify usesLiveCaseInsensitiveLookup() is called at most once per watch/add phase.
            AtomicInteger liveCalls = new AtomicInteger();
            ExternalCatalog countingCat = Mockito.mock(ExternalCatalog.class);
            Mockito.when(countingCat.getCatalogProperty()).thenReturn(Mockito.mock(CatalogProperty.class));
            Mockito.when(countingCat.getLowerCaseDatabaseNames()).thenReturn(1);
            Mockito.when(countingCat.getLowerCaseTableNames()).thenReturn(1);
            Mockito.when(countingCat.usesLiveCaseInsensitiveLookup()).thenAnswer(inv -> {
                liveCalls.incrementAndGet();
                return true;
            });
            Mockito.when(catalogMgr.getCatalog("ice_count")).thenReturn(countingCat);
            FullTableName mode1Tbl = new FullTableName("ice_count", "db", "t");
            SqlCacheMetadataVersions.Snapshot countSnap = tracker.snapshot();
            countSnap.watchTableName(mode1Tbl);
            countSnap.watchTable(12L, mode1Tbl, mode1Tbl);
            countSnap.addTable(12L, mode1Tbl);
            countSnap.clearWatched();
            Assertions.assertTrue(countSnap.isCurrent());
            Assertions.assertTrue(liveCalls.get() <= 3,
                    "live policy should be read at most once per phase, got " + liveCalls.get());
        }
    }

    @Test
    public void testSysTableFallbackDoesNotPromoteAliasDatabasePermanently() {
        SqlCacheMetadataVersions liveExternal = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EXACT);
        FullTableName sysLookup = new FullTableName("ice", "ı", "t$snapshots");
        FullTableName sysBase = new FullTableName("ice", "ı", "t");
        FullTableName canonicalBase = new FullTableName("ice", "i", "t");

        SqlCacheMetadataVersions.Snapshot snapshot = liveExternal.snapshot();
        snapshot.watchTableName(sysLookup);
        snapshot.watchTableName(sysBase);
        snapshot.watchTable(1L, canonicalBase, sysLookup, sysBase);
        snapshot.addTable(1L, canonicalBase);
        snapshot.clearWatched();
        Assertions.assertTrue(snapshot.isCurrent());

        liveExternal.invalidateNamespace("ice", "ı");
        Assertions.assertTrue(snapshot.isCurrent());
        liveExternal.invalidateTable(-1L, new FullTableName("ice", "i", "t$snapshots"));
        Assertions.assertFalse(snapshot.isCurrent());
    }

    @Test
    public void testLiveExternalQuotedDottedIAliasAdmitsAndInvalidates() {
        SqlCacheMetadataVersions liveExternal = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EXACT,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE);
        FullTableName quotedDottedI = new FullTableName("ice", "db", "İtems");
        FullTableName canonicalItems = new FullTableName("ice", "db", "items");
        SqlCacheMetadataVersions.Snapshot admitted = liveExternal.snapshot();
        admitted.watchTableName(quotedDottedI);
        admitted.watchTable(1L, canonicalItems, quotedDottedI);
        admitted.addTable(1L, canonicalItems);
        admitted.clearWatched();
        Assertions.assertTrue(admitted.isCurrent());

        liveExternal.invalidateTable(-1L, canonicalItems);
        Assertions.assertFalse(admitted.isCurrent());

        SqlCacheMetadataVersions.Snapshot raced = liveExternal.snapshot();
        raced.watchTableName(quotedDottedI);
        liveExternal.invalidateTable(-1L, canonicalItems);
        raced.watchTable(1L, canonicalItems, quotedDottedI);
        raced.addTable(1L, canonicalItems);
        raced.clearWatched();
        Assertions.assertFalse(raced.isCurrent());
    }

    @Test
    public void testLiveMode1DatabaseWatchUsesDefaultLocaleOnTurkishJvm() {
        Locale previous = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        try {
            SqlCacheMetadataVersions liveMode1 = SqlCacheMetadataVersions.withCaseFoldModes(
                    c -> SqlCacheMetadataVersions.CaseFoldMode.DEFAULT_LOCALE,
                    c -> SqlCacheMetadataVersions.CaseFoldMode.EXACT);
            FullTableName requested = new FullTableName("ice", "ITEMS", "t");
            FullTableName resolvedDotless = new FullTableName("ice", "ıtems", "t");
            SqlCacheMetadataVersions.Snapshot snapshot = liveMode1.snapshot();
            snapshot.watchTableName(requested);
            snapshot.watchTable(1L, resolvedDotless, requested);
            snapshot.addTable(1L, resolvedDotless);
            snapshot.clearWatched();
            Assertions.assertTrue(snapshot.isCurrent());

            liveMode1.invalidateNamespace("ice", "items");
            Assertions.assertTrue(snapshot.isCurrent());
            liveMode1.invalidateNamespace("ice", "ıtems");
            Assertions.assertFalse(snapshot.isCurrent());
        } finally {
            Locale.setDefault(previous);
        }
    }

    @Test
    public void testLiveExternalPublishedEntryInvalidatedByCaseVariantAndSysTableFallback() {
        SqlCacheMetadataVersions liveExternal = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE,
                catalog -> SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE);

        // 1. Published `SalesDb.Orders` must be invalidated by lowercase `orders` / `salesdb`.
        FullTableName canonical = new FullTableName("ice", "SalesDb", "Orders");
        FullTableName lowerLookup = new FullTableName("ice", "salesdb", "orders");
        SqlCacheMetadataVersions.Snapshot tableSnapshot = liveExternal.snapshot();
        tableSnapshot.watchTableName(lowerLookup);
        tableSnapshot.watchTable(1L, canonical, lowerLookup);
        tableSnapshot.addTable(1L, canonical);
        tableSnapshot.clearWatched();
        Assertions.assertTrue(tableSnapshot.isCurrent());
        liveExternal.invalidateTable(-1L, new FullTableName("ice", "SalesDb", "orders"));
        Assertions.assertFalse(tableSnapshot.isCurrent());

        SqlCacheMetadataVersions.Snapshot dbSnapshot = liveExternal.snapshot();
        dbSnapshot.watchTableName(lowerLookup);
        dbSnapshot.watchTable(1L, canonical, lowerLookup);
        dbSnapshot.addTable(1L, canonical);
        dbSnapshot.clearWatched();
        Assertions.assertTrue(dbSnapshot.isCurrent());
        liveExternal.invalidateNamespace("ice", "salesdb");
        Assertions.assertFalse(dbSnapshot.isCurrent());

        // 2. Case-variant system table fallback (`orders$snapshots` -> `Orders`) passes admission,
        //    and a subsequent CREATE TABLE `orders$snapshots` invalidates the published entry.
        FullTableName sysLookup = new FullTableName("ice", "SalesDb", "orders$snapshots");
        FullTableName sysBase = new FullTableName("ice", "SalesDb", "orders");
        SqlCacheMetadataVersions.Snapshot sysSnapshot = liveExternal.snapshot();
        sysSnapshot.watchTableName(sysLookup);
        sysSnapshot.watchTableName(sysBase);
        sysSnapshot.watchTable(2L, canonical, sysLookup, sysBase);
        sysSnapshot.addTable(2L, canonical);
        sysSnapshot.clearWatched();
        Assertions.assertTrue(sysSnapshot.isCurrent());
        liveExternal.invalidateTable(-1L, sysLookup);
        Assertions.assertFalse(sysSnapshot.isCurrent());
    }

    @Test
    public void testKeylessTableWatchProtectsSysTableRenameAndCanonicalRename() {
        FullTableName sysLookup = new FullTableName("ice", "db", "t$snapshots");
        FullTableName baseTable = new FullTableName("ice", "db", "t");
        FullTableName renamedTable = new FullTableName("ice", "db", "u");

        // Case 1: tableId == -1L literal `t$snapshots` renamed to `t` between lookup and watchTable.
        SqlCacheMetadataVersions.Snapshot sysRenamed = versions.snapshot();
        sysRenamed.watchTableName(sysLookup);
        sysRenamed.watchTableName(baseTable);
        versions.invalidateTable(-1L, sysLookup);
        sysRenamed.watchTable(-1L, baseTable, sysLookup, baseTable);
        sysRenamed.addTable(-1L, baseTable);
        sysRenamed.clearWatched();
        Assertions.assertFalse(sysRenamed.isCurrent());
        Assertions.assertFalse(sysRenamed.hasWatched());

        // Case 2: tableId == -1L canonical name changed between watchTable and addTable.
        SqlCacheMetadataVersions.Snapshot renamedAfterWatch = versions.snapshot();
        renamedAfterWatch.watchTableName(baseTable);
        renamedAfterWatch.watchTable(-1L, baseTable, baseTable);
        versions.invalidateTable(-1L, baseTable);
        renamedAfterWatch.addTable(-1L, renamedTable);
        renamedAfterWatch.clearWatched();
        Assertions.assertFalse(renamedAfterWatch.isCurrent());
        Assertions.assertFalse(renamedAfterWatch.hasWatched());
    }

    @Test
    public void testUnselectedCatalogModeSwitchOrMalformedConfigDoesNotPoisonQuery() {
        AtomicReference<SqlCacheMetadataVersions.CaseFoldMode> unusedExtMode =
                new AtomicReference<>(SqlCacheMetadataVersions.CaseFoldMode.ROOT_LOCALE);
        SqlCacheMetadataVersions custom = SqlCacheMetadataVersions.withCaseFoldModes(
                catalog -> {
                    if ("ext_broken".equals(catalog)) {
                        throw new NumberFormatException("invalid lower_case_database_names");
                    }
                    return "ext_unused".equals(catalog)
                            ? unusedExtMode.get() : SqlCacheMetadataVersions.CaseFoldMode.EXACT;
                },
                catalog -> {
                    if ("ext_broken".equals(catalog)) {
                        throw new NumberFormatException("invalid lower_case_table_names");
                    }
                    return "ext_unused".equals(catalog)
                            ? unusedExtMode.get() : SqlCacheMetadataVersions.CaseFoldMode.EXACT;
                });

        FullTableName internalTbl = new FullTableName("internal", "db", "t");
        FullTableName unusedExtTbl = new FullTableName("ext_unused", "db", "t");
        FullTableName brokenExtTbl = new FullTableName("ext_broken", "db", "t");

        // 1. Speculative candidate catalog switching mode or throwing NumberFormatException must
        //    neither crash nor poison a healthy query that only promotes `internal.db.t`.
        SqlCacheMetadataVersions.Snapshot healthy = custom.snapshot();
        healthy.watchTableName(internalTbl);
        healthy.watchTableName(unusedExtTbl);
        Assertions.assertDoesNotThrow(() -> healthy.watchTableName(brokenExtTbl));
        unusedExtMode.set(SqlCacheMetadataVersions.CaseFoldMode.EXACT);
        healthy.watchTable(10L, unusedExtTbl, unusedExtTbl);
        healthy.watchTable(1L, internalTbl, internalTbl);
        healthy.addTable(1L, internalTbl);
        healthy.clearWatched();
        Assertions.assertTrue(healthy.isCurrent());
        Assertions.assertFalse(healthy.hasWatched());

        // 2. Promoting the catalog whose mode switched or whose property was malformed rejects publication.
        unusedExtMode.set(SqlCacheMetadataVersions.CaseFoldMode.ROOT_LOCALE);
        SqlCacheMetadataVersions.Snapshot usesSwitched = custom.snapshot();
        usesSwitched.watchTableName(unusedExtTbl);
        unusedExtMode.set(SqlCacheMetadataVersions.CaseFoldMode.EXACT);
        usesSwitched.watchTable(10L, unusedExtTbl, unusedExtTbl);
        usesSwitched.addTable(10L, unusedExtTbl);
        usesSwitched.clearWatched();
        Assertions.assertFalse(usesSwitched.isCurrent());

        SqlCacheMetadataVersions.Snapshot usesBroken = custom.snapshot();
        Assertions.assertDoesNotThrow(() -> usesBroken.watchTableName(brokenExtTbl));
        Assertions.assertDoesNotThrow(() -> usesBroken.watchTable(11L, brokenExtTbl, brokenExtTbl));
        Assertions.assertDoesNotThrow(() -> usesBroken.addTable(11L, brokenExtTbl));
        usesBroken.clearWatched();
        Assertions.assertFalse(usesBroken.isCurrent());

        // 3. Invalidation hooks on a broken catalog must never throw.
        Assertions.assertDoesNotThrow(() -> custom.invalidateTable(11L, brokenExtTbl));
        Assertions.assertDoesNotThrow(() -> custom.invalidateNamespace("ext_broken", "db"));
    }

    @Test
    public void testExternalTableCaseFoldModeMatchesResolver() {
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(catalog.getCatalogProperty()).thenReturn(Mockito.mock(CatalogProperty.class));

        Mockito.when(catalog.getLowerCaseTableNames()).thenReturn(0);
        Mockito.when(catalog.usesLiveCaseInsensitiveLookup()).thenReturn(false);
        Assertions.assertEquals(SqlCacheMetadataVersions.CaseFoldMode.EXACT,
                SqlCacheMetadataVersions.tableCaseFoldModeForCatalog(catalog, "ext"));

        Mockito.when(catalog.getLowerCaseTableNames()).thenReturn(1);
        Assertions.assertEquals(SqlCacheMetadataVersions.CaseFoldMode.DEFAULT_LOCALE,
                SqlCacheMetadataVersions.tableCaseFoldModeForCatalog(catalog, "ext"));

        Mockito.when(catalog.getLowerCaseTableNames()).thenReturn(2);
        Assertions.assertEquals(SqlCacheMetadataVersions.CaseFoldMode.DEFAULT_LOCALE,
                SqlCacheMetadataVersions.tableCaseFoldModeForCatalog(catalog, "ext"));

        Mockito.when(catalog.usesLiveCaseInsensitiveLookup()).thenReturn(true);
        Assertions.assertEquals(SqlCacheMetadataVersions.CaseFoldMode.EQUALS_IGNORE_CASE,
                SqlCacheMetadataVersions.tableCaseFoldModeForCatalog(catalog, "ext"));

        Mockito.when(catalog.getLowerCaseTableNames()).thenReturn(1);
        Assertions.assertEquals(SqlCacheMetadataVersions.CaseFoldMode.DEFAULT_LOCALE,
                SqlCacheMetadataVersions.tableCaseFoldModeForCatalog(catalog, "ext"));
    }

    @Test
    void existingTableInvalidationPreservesLateBoundUnrelatedSnapshots() {
        SqlCacheMetadataVersions.Snapshot boundTarget = snapshot(1L, table);
        SqlCacheMetadataVersions.Snapshot lateControl = versions.snapshot();

        versions.invalidateExistingTable(1L, table);

        Assertions.assertFalse(boundTarget.isCurrent());
        lateControl.addTable(2L, new FullTableName("catalog", "db", "control"));
        Assertions.assertTrue(lateControl.isCurrent());
    }
}
