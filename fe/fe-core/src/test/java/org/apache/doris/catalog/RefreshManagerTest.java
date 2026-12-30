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

package org.apache.doris.catalog;

import org.apache.doris.common.Pair;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalObjectLog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HiveExternalMetaCache;
import org.apache.doris.datasource.lance.LanceExternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalMetaCache;
import org.apache.doris.persist.EditLog;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Optional;

public class RefreshManagerTest {

    @Test
    @SuppressWarnings("unchecked")
    void testColdKnownDatabaseReplayKeepsUnrelatedHotDatabase() {
        long catalogId = 81L;
        long coldDbId = 82L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbForReplay("cold_db")).thenReturn(Optional.empty());
        Mockito.when(catalog.getDbIdentityForReplay("cold_db", 0L))
                .thenReturn(Optional.of(Pair.of("CanonicalDb", coldDbId)));
        ExternalDatabase<?> hotDb = Mockito.mock(ExternalDatabase.class);
        Mockito.when(catalog.getDbForReplay("hot_db"))
                .thenReturn((Optional) Optional.of(hotDb));

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshDb(
                    ExternalObjectLog.createForRefreshDb(catalogId, "cold_db"));
            new RefreshManager().replayRefreshTable(
                    ExternalObjectLog.createForRefreshTable(catalogId, "cold_db", "tbl", 1L));
        }

        Mockito.verify(cacheMgr, Mockito.times(2)).invalidateDb(catalogId, coldDbId, "CanonicalDb");
        Mockito.verify(cacheMgr, Mockito.never()).invalidateCatalog(catalogId);
        Mockito.verify(hotDb, Mockito.never()).resetMetaToUninitialized();
    }

    @Test
    void testColdReboundPaimonReplayFencesOldRowCountsAroundSdkInvalidation() {
        long catalogId = 83L;
        long replacementDbId = 84L;
        PaimonExternalCatalog catalog = Mockito.mock(PaimonExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getLowerCaseDatabaseNames()).thenReturn(2);
        Mockito.when(catalog.getDbForReplay("Foo")).thenReturn(Optional.empty());
        Mockito.when(catalog.getDbIdentityForReplay("Foo", 0L))
                .thenReturn(Optional.of(Pair.of("FOO", replacementDbId)));
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshDb(ExternalObjectLog.createForRefreshDb(catalogId, "Foo"));
        }

        InOrder order = Mockito.inOrder(cacheMgr);
        order.verify(cacheMgr).invalidateRowCountCache(catalogId);
        order.verify(cacheMgr).invalidateDb(catalogId, replacementDbId, "FOO");
        order.verify(cacheMgr).invalidateCatalogByEngine(catalogId, PaimonExternalMetaCache.ENGINE);
        order.verify(cacheMgr).invalidateRowCountCache(catalogId);
    }

    @Test
    void testColdDatabaseReplayInvalidatesCatalogRowCount() {
        long catalogId = 51L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.empty());
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshDb(ExternalObjectLog.createForRefreshDb(catalogId, "db1"));
        }

        Mockito.verify(cacheMgr).invalidateCatalog(catalogId);
    }

    @Test
    void testLanceDatabaseReplayFencesRowCountBeforeRetiringAccess() {
        long catalogId = 52L;
        long dbId = 53L;
        LanceExternalCatalog catalog = Mockito.mock(LanceExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbIdentityForReplay("db1", 0L))
                .thenReturn(Optional.of(Pair.of("db1", dbId)));
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.empty());
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.doAnswer(invocation -> {
            Mockito.verify(cacheMgr).invalidateRowCountCache(catalogId, dbId);
            return null;
        }).when(catalog).invalidateTableAccessCache();
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshDb(ExternalObjectLog.createForRefreshDb(catalogId, "db1"));
        }

        Mockito.verify(catalog).invalidateTableAccessCache();
        Mockito.verify(cacheMgr).invalidateDb(catalogId, dbId, "db1");
    }

    @Test
    void testLanceLeaderDatabaseRefreshFencesRowCountBeforeRetiringAccess() throws Exception {
        long catalogId = 56L;
        long dbId = 57L;
        LanceExternalCatalog catalog = Mockito.mock(LanceExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getName()).thenReturn("lance");
        Mockito.doReturn(db).when(catalog).getDbOrDdlException("db1");
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.doReturn(catalog).when(db).getCatalog();
        Mockito.when(db.getFullName()).thenReturn("db1");
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog("lance");
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.doAnswer(invocation -> {
            Mockito.verify(cacheMgr).invalidateRowCountCache(catalogId, dbId);
            return null;
        }).when(catalog).invalidateTableAccessCache();
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().handleRefreshDb("lance", "db1");
        }

        Mockito.verify(catalog).invalidateTableAccessCache();
        Mockito.verify(db).resetMetaToUninitialized();
    }

    @Test
    void testColdLanceTableRefreshFencesRowCountBeforeRetiringAccess() throws Exception {
        LanceExternalCatalog catalog = Mockito.mock(LanceExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(catalog.getId()).thenReturn(54L);
        Mockito.doReturn(db).when(catalog).getDbNullable("db1");
        Mockito.when(db.getFullName()).thenReturn("db1");
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.doReturn(Optional.empty()).when(db).getTableForReplay("tbl1");
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog("lance");
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().handleRefreshTable("lance", "db1", "tbl1");
        }

        InOrder order = Mockito.inOrder(cacheMgr, catalog);
        order.verify(cacheMgr).invalidateRowCountCache(54L, "db1", "tbl1");
        order.verify(catalog).invalidateTableAccessCache();
    }

    @Test
    void testLanceTableReplayFencesRowCountBeforeRetiringAccess() {
        long catalogId = 54L;
        long dbId = 55L;
        LanceExternalCatalog catalog = Mockito.mock(LanceExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbIdentityForReplay("db1", 0L))
                .thenReturn(Optional.of(Pair.of("db1", dbId)));
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.empty());
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.doAnswer(invocation -> {
            Mockito.verify(cacheMgr).invalidateRowCountCache(catalogId, "db1", "tbl1");
            return null;
        }).when(catalog).invalidateTableAccessCache();
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshTable(
                    ExternalObjectLog.createForRefreshTable(catalogId, "db1", "tbl1", 1L));
        }

        Mockito.verify(catalog).invalidateTableAccessCache();
        Mockito.verify(cacheMgr).invalidateDb(catalogId, dbId, "db1");
    }

    @Test
    void testPartitionReplayInvalidatesRowCountBeforeCacheFailure() {
        long catalogId = 52L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        HMSExternalTable table = Mockito.mock(HMSExternalTable.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.of(db));
        Mockito.doReturn(Optional.of(table)).when(db).getTableForReplay("tbl1");

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        HiveExternalMetaCache hiveCache = Mockito.mock(HiveExternalMetaCache.class);
        Mockito.when(cacheMgr.hive(catalogId)).thenReturn(hiveCache);
        Mockito.doThrow(new IllegalStateException("partition cache failure"))
                .when(hiveCache).refreshAffectedPartitionsCache(
                        Mockito.eq(table), Mockito.anyList(), Mockito.anyList());
        Mockito.doThrow(new IllegalStateException("full cache failure"))
                .when(cacheMgr).invalidateTableCache(table);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        ExternalObjectLog log = ExternalObjectLog.createForRefreshPartitions(
                catalogId, "db1", "tbl1",
                java.util.Collections.singletonList("p=1"), java.util.Collections.emptyList(), 1L);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            // Replay cleanup failures are logged and swallowed so a committed refresh does not take
            // the FE down; the row-count fence must still have been published first.
            Assertions.assertDoesNotThrow(() -> new RefreshManager().replayRefreshTable(log));
        }

        Mockito.verify(cacheMgr, Mockito.times(2)).invalidateRowCountCache(table);
        Mockito.verify(table).unsetObjectCreated();
    }

    @Test
    void testPartitionReplayReloadsHeldHiveTableBeforeClosingRowCountFence() {
        long catalogId = 80L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        HMSExternalTable table = Mockito.mock(HMSExternalTable.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.of(db));
        Mockito.doReturn(Optional.of(table)).when(db).getTableForReplay("tbl1");

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        HiveExternalMetaCache hiveCache = Mockito.mock(HiveExternalMetaCache.class);
        Mockito.when(cacheMgr.hive(catalogId)).thenReturn(hiveCache);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        ExternalObjectLog log = ExternalObjectLog.createForRefreshPartitions(
                catalogId, "db1", "tbl1",
                java.util.Collections.singletonList("p=1"), java.util.Collections.emptyList(), 1L);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshTable(log);
        }

        InOrder order = Mockito.inOrder(hiveCache, table, cacheMgr);
        order.verify(hiveCache).refreshAffectedPartitionsCache(Mockito.eq(table), Mockito.anyList(),
                Mockito.anyList());
        order.verify(table).unsetObjectCreated();
        order.verify(cacheMgr).invalidateRowCountCache(table);
    }

    @Test
    void testAlterPartitionInvalidatesRowCountBeforeCacheFailure() throws Exception {
        long catalogId = 53L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        HMSExternalTable table = Mockito.mock(HMSExternalTable.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.doReturn(db).when(catalog).getDbNullable("db1");
        Mockito.doReturn(table).when(db).getTableNullable("tbl1");
        Mockito.when(table.getCatalog()).thenReturn(catalog);

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog("hms");
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.when(cacheMgr.hive(catalogId)).thenThrow(new IllegalStateException("partition cache failure"));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertThrows(IllegalStateException.class,
                    () -> new RefreshManager().refreshPartitions(
                            "hms", "db1", "tbl1", java.util.Collections.singletonList("p=1"), 1L, true));
        }

        Mockito.verify(cacheMgr, Mockito.times(2)).invalidateRowCountCache(catalogId, "db1", "tbl1");
    }

    @Test
    void testColdAlterPartitionEventFencesRowCountBeforeIgnoredTableMiss() throws Exception {
        long catalogId = 54L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.doReturn(db).when(catalog).getDbNullable("db1");
        Mockito.doReturn(null).when(db).getTableNullable("tbl1");

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog("hms");
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().refreshPartitions(
                    "hms", "db1", "tbl1", java.util.Collections.singletonList("p=1"), 1L, true);
        }

        Mockito.verify(cacheMgr, Mockito.times(2)).invalidateRowCountCache(catalogId, "db1", "tbl1");
        Mockito.verify(cacheMgr).invalidateTableByNameOrWider(catalogId, "db1", "tbl1");
        Mockito.verify(cacheMgr, Mockito.never()).hive(catalogId);
    }

    @Test
    void testSuccessfulPartitionRefreshClosesRowCountAdmissionWindow() throws Exception {
        long catalogId = 69L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        HMSExternalTable table = Mockito.mock(HMSExternalTable.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.doReturn(db).when(catalog).getDbNullable("db1");
        Mockito.doReturn(table).when(db).getTableNullable("tbl1");
        Mockito.when(table.getCatalog()).thenReturn(catalog);

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog("hms");
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        HiveExternalMetaCache hiveCache = Mockito.mock(HiveExternalMetaCache.class);
        Mockito.when(cacheMgr.hive(catalogId)).thenReturn(hiveCache);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().refreshPartitions(
                    "hms", "db1", "tbl1", java.util.Collections.singletonList("p=1"), 1L, true);
        }

        // One fence before the selective invalidation, one after it closes the admission window.
        Mockito.verify(cacheMgr, Mockito.times(2))
                .invalidateRowCountCache(catalogId, "db1", "tbl1");
    }

    @Test
    void testCommittedRefreshUsesHeldTableAndStillLogsAfterCacheFailure() {
        long catalogId = 55L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(db.getFullName()).thenReturn("db1");
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getDatabase()).thenReturn(db);
        Mockito.when(table.getName()).thenReturn("tbl1");
        Mockito.when(table.getNameWithFullQualifiers()).thenReturn("ctl.db1.tbl1");

        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.doThrow(new IllegalStateException("table cache failure"))
                .when(cacheMgr).invalidateTableCache(table);
        EditLog editLog = Mockito.mock(EditLog.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        Mockito.when(env.getEditLog()).thenReturn(editLog);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertDoesNotThrow(() -> new RefreshManager().refreshTableAfterCommit(table));
        }

        InOrder order = Mockito.inOrder(cacheMgr, editLog);
        order.verify(cacheMgr, Mockito.times(2)).invalidateRowCountCache(table);
        order.verify(cacheMgr).invalidateTableCache(table);
        order.verify(editLog).logRefreshExternalTable(Mockito.argThat(log ->
                log.getCatalogId() == catalogId
                        && "db1".equals(log.getDbName())
                        && "tbl1".equals(log.getTableName())));
    }

    @Test
    void testFullRefreshFencesHeldTableBeforeMetadataReset() {
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().refreshTableInternal(db, table, 0L);
        }
        InOrder order = Mockito.inOrder(cacheMgr, table);
        order.verify(cacheMgr).invalidateRowCountCache(table);
        order.verify(table).unsetObjectCreated();
        order.verify(cacheMgr).invalidateTableCache(table);
    }

    @Test
    void testWholeTableEventFencesRowCountBeforeIgnoredTableMiss() throws Exception {
        long catalogId = 56L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.doReturn(db).when(catalog).getDbNullable("db1");
        Mockito.doReturn(null).when(db).getTableNullable("tbl1");

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog("hms");
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().refreshExternalTableFromEvent("hms", "db1", "tbl1", 1L);
        }

        Mockito.verify(cacheMgr).invalidateRowCountCache(catalogId, "db1", "tbl1");
        Mockito.verify(cacheMgr).invalidateTableByNameOrWider(catalogId, "db1", "tbl1");
        Mockito.verify(cacheMgr, Mockito.never()).hive(catalogId);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testColdRefreshTableReplayWidensToCanonicalDatabaseScope() {
        long catalogId = 57L;
        long dbId = 58L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn((Optional) Optional.of(db));
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.when(db.getFullName()).thenReturn("MixedDb");
        Mockito.doReturn(Optional.empty()).when(db).getTableForReplay("tbl1");

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        ExternalObjectLog log = ExternalObjectLog.createForRefreshTable(catalogId, "db1", "tbl1", 1L);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshTable(log);
        }

        Mockito.verify(cacheMgr).invalidateRowCountCache(catalogId, dbId);
    }

    @Test
    void testColdRefreshDbReplayWidensToCatalogScope() {
        long catalogId = 59L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.empty());

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);

        ExternalObjectLog log = ExternalObjectLog.createForRefreshTable(catalogId, "db1", "tbl1", 1L);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshTable(log);
        }

        Mockito.verify(cacheMgr).invalidateCatalog(catalogId);
    }
}
