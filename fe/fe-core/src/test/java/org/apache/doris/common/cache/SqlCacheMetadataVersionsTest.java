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

import org.apache.doris.nereids.SqlCacheContext.FullTableName;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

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
        SqlCacheMetadataVersions caseInsensitive = new SqlCacheMetadataVersions(
                ignored -> true,
                ignored -> true);

        // 1. External session resolver aliases (`equalsIgnoreCase`: `ς`/`Σ`, `ıtems`/`Items`)
        //    must pass admission while keeping distinct Locale.ROOT keys (`I` vs `ı`) isolated.
        FullTableName requested = new FullTableName("ice", "ς", "ıtems");
        FullTableName stored = new FullTableName("ice", "Σ", "Items");
        SqlCacheMetadataVersions.Snapshot snapshot = caseInsensitive.snapshot();
        snapshot.watchTableName(requested);
        snapshot.watchTable(1L, stored, requested);
        snapshot.addTable(1L, stored);
        snapshot.clearWatched();
        Assertions.assertTrue(snapshot.isCurrent());

        // Distinct external mode-2 table `ı` must not invalidate warmed query on `I`.
        FullTableName externalI = new FullTableName("ice", "db", "I");
        FullTableName externalDotlessI = new FullTableName("ice", "db", "ı");
        SqlCacheMetadataVersions.Snapshot externalQuery = caseInsensitive.snapshot();
        externalQuery.watchTableName(externalI);
        externalQuery.watchTable(2L, externalI, externalI);
        externalQuery.addTable(2L, externalI);
        externalQuery.clearWatched();
        caseInsensitive.invalidateTable(-1L, externalDotlessI);
        Assertions.assertTrue(externalQuery.isCurrent());

        // 2. Internal mode-1 expanding (`İtems` -> `i\u0307tems`) and mode-2 supplementary-plane
        //    aliases (`𐐀tems` vs `𐐨tems`) match via whole-string lowercasing.
        FullTableName expandingRequested = new FullTableName("internal", "db", "İtems");
        FullTableName expandingStored = new FullTableName("internal", "db", "İtems".toLowerCase());
        SqlCacheMetadataVersions.Snapshot expandingQuery = caseInsensitive.snapshot();
        expandingQuery.watchTableName(expandingRequested);
        expandingQuery.watchTable(3L, expandingStored, expandingRequested);
        expandingQuery.addTable(3L, expandingStored);
        expandingQuery.clearWatched();
        Assertions.assertTrue(expandingQuery.isCurrent());

        FullTableName supplementaryRequested = new FullTableName("internal", "db", "𐐨tems");
        FullTableName supplementaryStored = new FullTableName("internal", "db", "𐐀tems");
        SqlCacheMetadataVersions.Snapshot supplementaryQuery = caseInsensitive.snapshot();
        supplementaryQuery.watchTableName(supplementaryRequested);
        supplementaryQuery.watchTable(4L, supplementaryStored, supplementaryRequested);
        supplementaryQuery.addTable(4L, supplementaryStored);
        supplementaryQuery.clearWatched();
        Assertions.assertTrue(supplementaryQuery.isCurrent());

        caseInsensitive.invalidateTable(-1L, stored);
        Assertions.assertFalse(snapshot.isCurrent());
    }
}
