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

import org.apache.doris.datasource.CatalogLog;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalObjectLog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HiveExternalMetaCache;
import org.apache.doris.datasource.hive.HiveExternalMetaCache.HivePartitionValues;
import org.apache.doris.datasource.hive.HiveExternalMetaCache.PartitionValueCacheKey;
import org.apache.doris.datasource.metacache.MetaCacheEntry;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Optional;

public class RefreshManagerReplayTest {

    @Test
    public void testReplayRefreshCatalogContainsInvalidationFailure() {
        long catalogId = 1L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(catalog.isInternalCatalog()).thenReturn(false);
        Mockito.doThrow(new RuntimeException("injected catalog invalidation failure"))
                .when(catalog).onRefreshCache(true);
        Env env = mockEnv(catalogId, catalog);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            CatalogLog log = CatalogLog.createForRefreshCatalog(catalogId, true);
            Assertions.assertDoesNotThrow(() -> new RefreshManager().replayRefreshCatalog(log));
        }
    }

    @Test
    public void testReplayRefreshDbContainsInvalidationFailure() {
        long catalogId = 2L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        @SuppressWarnings("unchecked")
        ExternalDatabase<ExternalTable> db = Mockito.mock(ExternalDatabase.class);
        Mockito.doThrow(new RuntimeException("injected db invalidation failure"))
                .when(db).resetMetaToUninitialized();
        Mockito.doReturn(Optional.of(db)).when(catalog).getDbForReplay("db");
        Env env = mockEnv(catalogId, catalog);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            ExternalObjectLog log = ExternalObjectLog.createForRefreshDb(catalogId, "db");
            Assertions.assertDoesNotThrow(() -> new RefreshManager().replayRefreshDb(log));
        }
    }

    @Test
    public void testReplayRefreshTableContainsInvalidationFailure() {
        long catalogId = 3L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        @SuppressWarnings("unchecked")
        ExternalDatabase<ExternalTable> db = Mockito.mock(ExternalDatabase.class);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.doReturn(Optional.of(table)).when(db).getTableForReplay("table");
        Mockito.doReturn(Optional.of(db)).when(catalog).getDbForReplay("db");
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.doThrow(new RuntimeException("injected table invalidation failure"))
                .when(cacheMgr).invalidateTableCache(Mockito.any());
        Env env = mockEnv(catalogId, catalog);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            ExternalObjectLog log = ExternalObjectLog.createForRefreshTable(catalogId, "db", "table", 0L);
            Assertions.assertDoesNotThrow(() -> new RefreshManager().replayRefreshTable(log));
        }
    }

    @Test
    public void testReplayRefreshColdTableRetiresResidentEngineEntries() {
        long catalogId = 4L;
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        @SuppressWarnings("unchecked")
        ExternalDatabase<ExternalTable> db = Mockito.mock(ExternalDatabase.class);
        Mockito.doReturn(Optional.of(db)).when(catalog).getDbForReplay("db");
        Mockito.doReturn(Optional.empty()).when(db).getTableForReplay("table");
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.when(db.getId()).thenReturn(5L);
        Mockito.when(db.hasLocalTableName("table")).thenReturn(true);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = mockEnv(catalogId, catalog);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshTable(
                    ExternalObjectLog.createForRefreshTable(catalogId, "db", "table", 0L));
        }
        Mockito.verify(cacheMgr).invalidateTableByNameOrWider(catalogId, "db", "table");
    }

    @ParameterizedTest
    @CsvSource({
            "0,true,false", "1,true,false", "2,true,false",
            "0,false,false", "1,false,false", "2,false,false",
            "1,true,true", "2,true,true"
    })
    public void testHiveTableReplayKeepsSiblingPartitions(int mode, boolean explicit, boolean resident) {
        long catalogId = 5L;
        HMSExternalCatalog catalog = Mockito.spy(
                new HMSExternalCatalog(catalogId, "hms", null, Collections.emptyMap(), ""));
        Mockito.doReturn(mode).when(catalog).getLowerCaseTableNames();
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.doReturn(Optional.of(db)).when(catalog).getDbForReplay("db");
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.when(db.hasLocalTableName("target")).thenReturn(true);
        if (resident) {
            ExternalTable table = Mockito.mock(ExternalTable.class);
            Mockito.when(table.getCatalog()).thenReturn(catalog);
            Mockito.when(table.getDb()).thenReturn(db);
            Mockito.when(table.getDbName()).thenReturn("db");
            Mockito.when(table.getName()).thenReturn("target");
            Mockito.doReturn(Optional.of(table)).when(db).getTableForReplay("target");
        } else {
            Mockito.doReturn(Optional.empty()).when(db).getTableForReplay("target");
        }
        Mockito.doCallRealMethod().when(db).invalidateTableLookupDependencies();
        Env env = mockEnv(catalogId, catalog);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            ExternalMetaCacheMgr caches = new ExternalMetaCacheMgr(true);
            Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
            HiveExternalMetaCache hive = caches.hive(catalogId);
            MetaCacheEntry<PartitionValueCacheKey, HivePartitionValues> partitions = hive.entry(catalogId,
                    HiveExternalMetaCache.ENTRY_PARTITION_VALUES,
                    PartitionValueCacheKey.class, HivePartitionValues.class);
            PartitionValueCacheKey target = new PartitionValueCacheKey(
                    NameMapping.createForTest(catalogId, "db", "target"), Collections.singletonList(Type.STRING));
            PartitionValueCacheKey sibling = new PartitionValueCacheKey(
                    NameMapping.createForTest(catalogId, "db", "sibling"), Collections.singletonList(Type.STRING));
            PartitionValueCacheKey alias = new PartitionValueCacheKey(
                    NameMapping.createForTest(catalogId, "db", "Target"), Collections.singletonList(Type.STRING));
            HivePartitionValues retained = new HivePartitionValues();
            hive.putPartitionValuesCacheForTest(sibling, retained);
            hive.putPartitionValuesCacheForTest(target, new HivePartitionValues());
            hive.putPartitionValuesCacheForTest(alias, new HivePartitionValues());
            Assertions.assertNotNull(partitions.getIfPresent(target));
            Assertions.assertNotNull(partitions.getIfPresent(alias));

            new RefreshManager().replayRefreshTable(
                    ExternalObjectLog.createForRefreshTable(catalogId, "db", "target", 0L, explicit));

            Assertions.assertNull(partitions.getIfPresent(target));
            Assertions.assertSame(retained, partitions.getIfPresent(sibling));
            if (mode == 0) {
                Assertions.assertNotNull(partitions.getIfPresent(alias));
            } else {
                Assertions.assertNull(partitions.getIfPresent(alias));
            }
            Mockito.verify(db, Mockito.times(explicit ? 1 : 0)).invalidateTableLookup("target");
            Mockito.verify(db, Mockito.never()).getTableNullable(Mockito.anyString());
        }
    }

    @Test
    public void testColdHiveReplayWithoutLocalMappingKeepsWiderInvalidation() {
        long catalogId = 6L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getLowerCaseTableNames()).thenReturn(2);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.doReturn(Optional.of(db)).when(catalog).getDbForReplay("db");
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.when(db.hasLocalTableName("missing")).thenReturn(false);
        ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = mockEnv(catalogId, catalog);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            new RefreshManager().replayRefreshTable(
                    ExternalObjectLog.createForRefreshTable(catalogId, "db", "missing", 0L));
        }
        Mockito.verify(db).retireAllTableObjectsWithoutEngineInvalidation();
        Mockito.verify(caches).invalidateTableByNameOrWider(catalogId, "db", "missing");
    }

    private Env mockEnv(long catalogId, ExternalCatalog catalog) {
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog(catalogId);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        return env;
    }
}
