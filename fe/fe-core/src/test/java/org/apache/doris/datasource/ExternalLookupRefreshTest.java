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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.RefreshManager;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.metacache.CacheSpec;
import org.apache.doris.datasource.metacache.MetaCache;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class ExternalLookupRefreshTest {
    @Test
    void uninitializedPinnedReadDoesNotWaitForCatalogInitialization() throws Exception {
        verifyIneligiblePinnedReadDoesNotWait(0);
    }

    @Test
    void uncachedPinnedReadDoesNotWaitForCatalogInitialization() throws Exception {
        verifyIneligiblePinnedReadDoesNotWait(1);
    }

    @Test
    void retiredEpochPinnedReadDoesNotWaitForCatalogInitialization() throws Exception {
        verifyIneligiblePinnedReadDoesNotWait(2);
    }

    @Test
    void sessionBypassPinnedReadDoesNotWaitForCatalogInitialization() throws Exception {
        verifyIneligiblePinnedReadDoesNotWait(3);
    }

    private void verifyIneligiblePinnedReadDoesNotWait(int state) throws Exception {
        ExternalCatalog catalog = lookupRefreshCatalog();
        ExternalDatabase<?> database = lookupDatabase(catalog);
        if (state == 0) {
            Deencapsulation.setField(database, "initialized", false);
        } else if (state == 1) {
            Deencapsulation.setField(database, "metaCache", null);
        } else if (state == 2) {
            Mockito.when(catalog.isMetadataLoadEpochCurrent(Mockito.anyLong())).thenReturn(false);
        } else {
            Mockito.when(catalog.shouldBypassTableNameCache(Mockito.any())).thenReturn(true);
        }
        ExternalTable table = new ExternalTable();
        table.setDb(database);
        java.util.concurrent.CountDownLatch initializing = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch finishInitialization = new java.util.concurrent.CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        java.util.concurrent.Future<?> initializer = executor.submit(() -> {
            synchronized (catalog) {
                initializing.countDown();
                Assertions.assertTrue(finishInitialization.await(10, java.util.concurrent.TimeUnit.SECONDS));
            }
            return null;
        });
        try {
            Assertions.assertTrue(initializing.await(10, java.util.concurrent.TimeUnit.SECONDS));
            // Pinned schema projection needs neither the replacement runtime nor a cleanup
            // observation on this retired DB. It must finish while initialization is still blocked.
            java.util.concurrent.Future<String> read = executor.submit(
                    () -> table.withMissingTableRepair(() -> "pinned schema"));
            Assertions.assertEquals("pinned schema", read.get(2, java.util.concurrent.TimeUnit.SECONDS));
        } finally {
            finishInitialization.countDown();
            try {
                initializer.get(10, java.util.concurrent.TimeUnit.SECONDS);
            } finally {
                executor.shutdownNow();
            }
        }
        Mockito.verify(catalog, Mockito.never()).observeTableLookupRefreshGeneration();
    }

    @Test
    void missingReadStartedDuringRefreshCannotRetireReplacementAfterRefreshFinishes() {
        ExternalCatalog catalog = lookupRefreshCatalog();
        Runnable finished = lookupDatabase(catalog).beginTableMetadataRefresh().get();
        ExternalDatabase<?> replacement = lookupDatabase(catalog);
        ExternalTable table = new ExternalTable();
        table.name = "t";
        table.setDb(replacement);
        table.setRemoteName("t");
        @SuppressWarnings("unchecked")
        MetaCache<ExternalTable> cache = Deencapsulation.getField(replacement, "metaCache");
        AtomicInteger repairs = new AtomicInteger();
        Mockito.doReturn(Optional.of((Runnable) repairs::incrementAndGet)).when(cache).observeLookup(
                Mockito.eq("t"), Mockito.eq("t"), Mockito.same(table), Mockito.eq(false), Mockito.any());
        Mockito.doAnswer(call -> ((java.util.function.BooleanSupplier) call.getArgument(1)).getAsBoolean())
                .when(catalog).executeIfDatabaseCurrent(Mockito.same(replacement), Mockito.any());
        Env env = Mockito.mock(Env.class);
        CatalogMgr manager = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(manager);
        Mockito.doReturn(catalog).when(manager).getCatalog(0L);
        RuntimeException missing = new org.apache.iceberg.exceptions.NoSuchTableException("old query missed t");
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertSame(missing, Assertions.assertThrows(RuntimeException.class,
                    () -> table.withMissingTableRepair(() -> {
                        // The remote response arrives after the refresh has finished. This query
                        // began on an object admitted while the old database was being refreshed.
                        finished.run();
                        throw missing;
                    })));
            Assertions.assertEquals(0, repairs.get());
            Assertions.assertSame(missing, Assertions.assertThrows(RuntimeException.class,
                    () -> table.withMissingTableRepair(() -> {
                        throw missing;
                    })));
            Assertions.assertEquals(1, repairs.get());
        }
    }

    @Test
    void refreshCommandsEventsAndReplayFenceColdDatabaseResolution() throws Exception {
        for (int route = 0; route < 6; route++) {
            ExternalCatalog catalog = lookupRefreshCatalog();
            CatalogMgr manager = Mockito.mock(CatalogMgr.class);
            Mockito.doReturn(catalog).when(manager).getCatalog("catalog");
            Mockito.doReturn(catalog).when(manager).getCatalog(0L);
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getCatalogMgr()).thenReturn(manager);
            ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
            Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
            org.mockito.stubbing.Answer<Object> duringResolution = call -> {
                Assertions.assertFalse(Thread.holdsLock(catalog));
                Assertions.assertFalse(catalog.observeTableLookupRefreshGeneration().isPresent());
                // Neither normal cache eviction nor the cold-cache path can reset the root fence.
                Assertions.assertFalse(lookupDatabase(catalog).observeTableLookup(new ExternalTable()).isPresent());
                throw new IllegalStateException("database resolution failed");
            };
            Mockito.doAnswer(duringResolution).when(catalog).getDbNullable("db");
            Mockito.doAnswer(duringResolution).when(catalog).getDbOrDdlException("db");
            Mockito.doAnswer(duringResolution).when(catalog).getDbForReplay("db");
            RefreshManager refresh = new RefreshManager();
            final int selected = route;
            org.junit.jupiter.api.function.Executable run = () -> {
                switch (selected) {
                    case 0:
                        refresh.handleRefreshDb("catalog", "db");
                        break;
                    case 1:
                        refresh.handleRefreshTable("catalog", "db", "t");
                        break;
                    case 2:
                        refresh.refreshExternalTableFromEvent("catalog", "db", "t", 1L);
                        break;
                    case 3:
                        refresh.refreshPartitions("catalog", "db", "t", java.util.Collections.emptyList(), 1L, true);
                        break;
                    case 4:
                        refresh.replayRefreshDb(ExternalObjectLog.createForRefreshDb(catalog.getId(), "db"));
                        break;
                    default:
                        refresh.replayRefreshTable(ExternalObjectLog.createForRefreshTable(
                                catalog.getId(), "db", "t", 1L, true));
                        break;
                }
            };
            try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
                mocked.when(Env::getCurrentEnv).thenReturn(env);
                if (route < 4) {
                    Assertions.assertThrows(IllegalStateException.class, run);
                } else {
                    Assertions.assertDoesNotThrow(run);
                }
                Assertions.assertTrue(catalog.observeTableLookupRefreshGeneration().isPresent());
                Assertions.assertEquals(2, catalog.getTableLookupRefreshGeneration());
            }
        }
    }

    @Test
    void catalogRefreshProtectsReplacementDatabaseAndOverlappingIntervals() {
        ExternalCatalog catalog = lookupRefreshCatalog();
        ExternalDatabase<?> oldDatabase = lookupDatabase(catalog);
        Runnable finishFirst = oldDatabase.beginTableMetadataRefresh().get();
        // Normal object-cache eviction admits a replacement with a new MetaCache. It must still
        // inherit the catalog's active refresh interval instead of authorizing a delayed absence.
        ExternalDatabase<?> replacement = lookupDatabase(catalog);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Assertions.assertFalse(replacement.observeTableLookup(table).isPresent());
        Runnable finishSecond = replacement.beginTableMetadataRefresh().get();
        finishFirst.run();
        Assertions.assertFalse(catalog.observeTableLookupRefreshGeneration().isPresent());
        Assertions.assertFalse(replacement.observeTableLookup(table).isPresent());
        finishSecond.run();
        Assertions.assertTrue(catalog.observeTableLookupRefreshGeneration().isPresent());
        Assertions.assertEquals(4, catalog.getTableLookupRefreshGeneration());
    }

    @Test
    void oldMissingResultCannotCleanRecreatedTableAfterRefresh() {
        ExternalCatalog catalog = lookupRefreshCatalog();
        ExternalDatabase<?> database = lookupDatabase(catalog);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t");
        Mockito.when(table.getRemoteName()).thenReturn("t");
        @SuppressWarnings("unchecked")
        MetaCache<ExternalTable> cache = Deencapsulation.getField(database, "metaCache");
        AtomicInteger repairs = new AtomicInteger();
        Mockito.doReturn(Optional.of((Runnable) repairs::incrementAndGet)).when(cache).observeLookup(
                Mockito.eq("t"), Mockito.eq("t"), Mockito.same(table), Mockito.eq(false), Mockito.any());
        Mockito.doAnswer(call -> ((java.util.function.BooleanSupplier) call.getArgument(1)).getAsBoolean())
                .when(catalog).executeIfDatabaseCurrent(Mockito.same(database), Mockito.any());
        Env env = Mockito.mock(Env.class);
        CatalogMgr manager = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(manager);
        Mockito.doReturn(catalog).when(manager).getCatalog(0L);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            Runnable oldMissing = database.observeTableLookup(table).get();
            catalog.beginTableLookupRefresh();
            Assertions.assertFalse(database.observeTableLookup(table).isPresent());
            catalog.endTableLookupRefresh();
            oldMissing.run();
            Assertions.assertEquals(0, repairs.get());
            // A new observation remains eligible, so refresh does not permanently disable repair.
            database.observeTableLookup(table).get().run();
            Assertions.assertEquals(1, repairs.get());
        }
    }

    @Test
    void catalogRefreshAndTruncateReplayReleaseGuardOnFailure() {
        ExternalCatalog catalog = lookupRefreshCatalog();
        ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
        Mockito.doCallRealMethod().when(catalog).onRefreshCache(Mockito.anyBoolean());
        Mockito.doAnswer(call -> {
            Assertions.assertFalse(Thread.holdsLock(catalog));
            Assertions.assertFalse(catalog.observeTableLookupRefreshGeneration().isPresent());
            Assertions.assertFalse(lookupDatabase(catalog).observeTableLookup(new ExternalTable()).isPresent());
            throw new IllegalStateException("invalidation failed");
        }).when(caches).invalidateCatalog(0L);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertThrows(IllegalStateException.class, () -> catalog.onRefreshCache(true));
            Assertions.assertTrue(catalog.observeTableLookupRefreshGeneration().isPresent());
            catalog.onRefreshCache(false);
            Assertions.assertTrue(catalog.observeTableLookupRefreshGeneration().isPresent());
        }
        org.apache.doris.datasource.operations.ExternalMetadataOps ops =
                Mockito.mock(org.apache.doris.datasource.operations.ExternalMetadataOps.class);
        Deencapsulation.setField(catalog, "metadataOps", ops);
        Mockito.doCallRealMethod().when(catalog).replayTruncateTable(Mockito.any());
        Mockito.doAnswer(call -> {
            Assertions.assertFalse(catalog.observeTableLookupRefreshGeneration().isPresent());
            throw new IllegalStateException("truncate invalidation failed");
        }).when(ops).afterTruncateTable(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong());
        org.apache.doris.persist.TruncateTableInfo info = Mockito.mock(
                org.apache.doris.persist.TruncateTableInfo.class);
        Mockito.when(info.getDb()).thenReturn("db");
        Mockito.when(info.getTable()).thenReturn("t");
        Assertions.assertThrows(IllegalStateException.class, () -> catalog.replayTruncateTable(info));
        Assertions.assertTrue(catalog.observeTableLookupRefreshGeneration().isPresent());
    }

    private ExternalCatalog lookupRefreshCatalog() {
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.doCallRealMethod().when(catalog).beginTableLookupRefresh();
        Mockito.doCallRealMethod().when(catalog).endTableLookupRefresh();
        Mockito.when(catalog.observeTableLookupRefreshGeneration()).thenCallRealMethod();
        Mockito.when(catalog.getTableLookupRefreshGeneration()).thenCallRealMethod();
        Mockito.when(catalog.isMetadataLoadEpochCurrent(Mockito.anyLong())).thenReturn(true);
        return catalog;
    }

    private ExternalDatabase<?> lookupDatabase(ExternalCatalog catalog) {
        ExternalDatabase<?> database = new org.apache.doris.datasource.test.TestExternalDatabase(
                catalog, 1L, "db", "db");
        Deencapsulation.setField(database, "metaCache", Mockito.mock(MetaCache.class));
        Deencapsulation.setField(database, "initialized", true);
        return database;
    }

    @Test
    void sessionBypassDoesNotObserveSharedLookup() {
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(catalog.observeTableLookupRefreshGeneration()).thenReturn(OptionalLong.of(0));
        Mockito.when(catalog.shouldBypassTableNameCache(Mockito.any())).thenReturn(true);
        ExternalDatabase<?> database = Mockito.mock(ExternalDatabase.class, Mockito.CALLS_REAL_METHODS);
        MetaCache<?> cache = Mockito.mock(MetaCache.class);
        Deencapsulation.setField(database, "extCatalog", catalog);
        Deencapsulation.setField(database, "metaCache", cache);
        Deencapsulation.setField(database, "initialized", true);
        Assertions.assertFalse(database.observeTableLookup(Mockito.mock(ExternalTable.class)).isPresent());
        Mockito.verifyNoInteractions(cache);
    }

    @Test
    void removedResourcesReleaseOutsideTheRepairGuardWithoutRemovingReplacement() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Object guard = new Object();
        AtomicReference<String> retired = new AtomicReference<>();
        AtomicBoolean retiredUnderGuard = new AtomicBoolean();
        MetaCacheEntry<String, String> entry = new MetaCacheEntry<>("deferred", ignored -> "loaded",
                CacheSpec.of(true, -1, 10), executor, false, false, null, null, null,
                value -> {
                    retiredUnderGuard.set(Thread.holdsLock(guard));
                    retired.set(value);
                    return value;
                }, (key, token) -> { }, null, false);
        try {
            entry.put("t", "old");
            MetaCacheEntry.runWithDeferredRemovalCallbacks(() -> {
                synchronized (guard) {
                    entry.invalidateKey("t");
                    Assertions.assertNull(entry.getIfPresent("t"));
                    Assertions.assertNull(retired.get());
                    entry.put("t", "replacement");
                }
            });
            Assertions.assertEquals("old", retired.get());
            Assertions.assertFalse(retiredUnderGuard.get());
            Assertions.assertEquals("replacement", entry.getIfPresent("t"));
            Assertions.assertThrows(IllegalStateException.class, () ->
                    MetaCacheEntry.runWithDeferredRemovalCallbacks(() -> {
                        entry.invalidateKey("t");
                        throw new IllegalStateException("guarded cleanup failed");
                    }));
            Assertions.assertEquals("replacement", retired.get());
            entry.put("t", "after-failure");
            entry.invalidateKey("t");
            Assertions.assertEquals("after-failure", retired.get());
        } finally {
            entry.close();
            executor.shutdownNow();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void parentObjectGuardIsAcquiredBeforeCatalogMonitor() {
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        ExternalDatabase<?> database = Mockito.spy(new org.apache.doris.datasource.test.TestExternalDatabase(
                catalog, 1L, "db", "db"));
        MetaCache<ExternalTable> cache = Mockito.mock(MetaCache.class);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t");
        Mockito.when(table.getRemoteName()).thenReturn("t");
        Deencapsulation.setField(database, "extCatalog", catalog);
        Deencapsulation.setField(database, "metaCache", cache);
        Deencapsulation.setField(database, "initialized", true);
        Mockito.when(catalog.isMetadataLoadEpochCurrent(Mockito.anyLong())).thenReturn(true);
        Mockito.when(catalog.observeTableLookupRefreshGeneration()).thenReturn(OptionalLong.of(0));
        Mockito.doReturn(Optional.of((Runnable) () -> { })).when(cache).observeLookup(
                Mockito.eq("t"), Mockito.eq("t"), Mockito.same(table), Mockito.eq(false), Mockito.any());
        Mockito.doAnswer(call -> {
            // A parent loader may already hold this key while waiting for the catalog monitor.
            Assertions.assertFalse(Thread.holdsLock(catalog));
            return false;
        }).when(catalog).executeIfDatabaseCurrent(Mockito.same(database), Mockito.any());
        database.observeTableLookup(table).get().run();
        Mockito.verify(catalog).executeIfDatabaseCurrent(Mockito.same(database), Mockito.any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void retiredParentObservationDoesNotInitializeBeforePinnedRead() {
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        ExternalDatabase<?> database = new org.apache.doris.datasource.test.TestExternalDatabase(
                catalog, 1L, "db", "db");
        Deencapsulation.setField(database, "initialized", true);
        Deencapsulation.setField(database, "metaCache", Mockito.mock(MetaCache.class));
        // A parent reset advances its epoch while this old DB still retains its local table/schema.
        Mockito.when(catalog.isMetadataLoadEpochCurrent(Mockito.anyLong())).thenReturn(false);
        Mockito.doThrow(new IllegalStateException("remote catalog is unavailable"))
                .when(catalog).acquireMetadataLoadEpoch();
        ExternalTable table = new ExternalTable();
        table.setDb(database);
        Assertions.assertEquals("pinned schema", table.withMissingTableRepair(() -> "pinned schema"));
        Mockito.verify(catalog, Mockito.never()).acquireMetadataLoadEpoch();
    }

    @Test
    void transientEnumerationFailurePreservesNumericIdentityForRecovery() {
        org.apache.doris.datasource.test.TestExternalCatalog catalog =
                Mockito.mock(org.apache.doris.datasource.test.TestExternalCatalog.class);
        org.apache.doris.datasource.test.TestExternalDatabase database = Mockito.spy(
                new org.apache.doris.datasource.test.TestExternalDatabase(catalog, 1L, "db", "db"));
        AtomicBoolean unavailable = new AtomicBoolean(true);
        Mockito.doAnswer(ignored -> {
            if (unavailable.get()) {
                throw new IllegalStateException("metastore timeout");
            }
            return java.util.Collections.singleton("a");
        }).when(database).getTableNamesWithLock();
        ExecutorService executor = Executors.newCachedThreadPool();
        MetaCache<org.apache.doris.datasource.test.TestExternalTable> cache = new MetaCache<>("db", executor,
                java.util.OptionalLong.empty(), java.util.OptionalLong.empty(), 10,
                ignored -> java.util.Collections.singletonList(org.apache.doris.common.Pair.of("a", "a")),
                name -> Optional.ofNullable(database.buildTableForInit(name, name, 7L, catalog, database, true)),
                null);
        try {
            cache.updateCache("a", "a", Mockito.mock(
                    org.apache.doris.datasource.test.TestExternalTable.class), 7L);
            com.github.benmanes.caffeine.cache.Cache<?, ?> values =
                    Deencapsulation.getField(cache, "metaObjCache");
            values.invalidateAll();
            Assertions.assertThrows(IllegalStateException.class, () -> cache.getMetaObjById(7L, false));
            Assertions.assertEquals("a", cache.getNameByIdIfPresent(7L).get());
            unavailable.set(false);
            cache.refreshNames();
            Assertions.assertTrue(cache.getMetaObjById(7L, false).isPresent());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void missingHmsSchemaRepairsLookupWithoutNoSuchObjectCause() {
        ExternalDatabase<?> database = Mockito.mock(ExternalDatabase.class);
        AtomicInteger repairs = new AtomicInteger();
        Mockito.when(database.observeTableLookup(Mockito.any())).thenReturn(Optional.of(repairs::incrementAndGet));
        ExternalTable table = new ExternalTable();
        table.setDb(database);
        RuntimeException missing = new RuntimeException(
                new org.apache.hadoop.hive.metastore.api.UnknownTableException("missing"));
        Assertions.assertSame(missing, Assertions.assertThrows(RuntimeException.class,
                () -> table.withMissingTableRepair(() -> {
                    throw missing;
                })));
        Assertions.assertEquals(1, repairs.get());
    }

    @Test
    void definiteMissingRepairsButTimeoutDoesNot() {
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        AtomicInteger repairs = new AtomicInteger();
        Mockito.when(db.observeTableLookup(Mockito.any())).thenReturn(Optional.of(repairs::incrementAndGet));
        ExternalTable table = new ExternalTable();
        table.setDb(db);
        RuntimeException missing = new RuntimeException(new org.apache.hadoop.hive.metastore.api.NoSuchObjectException());
        Assertions.assertSame(missing, Assertions.assertThrows(RuntimeException.class,
                () -> table.withMissingTableRepair(() -> {
                    throw missing;
                })));
        Assertions.assertEquals(1, repairs.get());
        RuntimeException timeout = new RuntimeException("metastore timeout");
        Assertions.assertSame(timeout, Assertions.assertThrows(RuntimeException.class,
                () -> table.withMissingTableRepair(() -> {
                    throw timeout;
                })));
        Assertions.assertEquals(1, repairs.get());
        RuntimeException icebergMissing = new org.apache.iceberg.exceptions.NoSuchTableException("missing");
        Assertions.assertSame(icebergMissing, Assertions.assertThrows(RuntimeException.class,
                () -> table.withMissingTableRepair(() -> {
                    throw icebergMissing;
                })));
        Assertions.assertEquals(2, repairs.get());
        synchronized (table) {
            Assertions.assertSame(missing, Assertions.assertThrows(RuntimeException.class,
                    () -> table.withMissingTableRepair(() -> {
                        throw missing;
                    })));
        }
        Assertions.assertEquals(2, repairs.get());
    }

    @Test
    void explicitRefreshLogsLookupInvalidationAndOrdinaryWriteDoesNot() throws Exception {
        verifyRefresh(true);
        verifyRefresh(false);
    }

    private void verifyRefresh(boolean explicit) throws Exception {
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog("catalog");
        Mockito.doReturn(db).when(catalog).getDbNullable("db");
        Mockito.doReturn(Optional.of(table)).when(db).getTableForReplay("Foo");
        Mockito.when(catalog.getId()).thenReturn(1L);
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(catalog.getLowerCaseTableNames()).thenReturn(2);
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.doCallRealMethod().when(db).invalidateTableLookupDependencies();
        Mockito.when(table.getName()).thenReturn("Foo");
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getDatabase()).thenReturn(db);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            if (explicit) {
                new RefreshManager().handleRefreshTable("catalog", "db", "Foo");
                Mockito.verify(db).invalidateTableLookup("Foo");
                Mockito.verify(caches).invalidateDb(db);
                Mockito.verify(caches, Mockito.times(2)).invalidateRowCountCache(1L, 0L);
            } else {
                new RefreshManager().refreshTableAfterCommit(table);
                Mockito.verify(db, Mockito.never()).invalidateTableLookup(Mockito.anyString());
                Mockito.verify(caches, Mockito.never()).invalidateDb(db);
            }
            ArgumentCaptor<ExternalObjectLog> log = ArgumentCaptor.forClass(ExternalObjectLog.class);
            Mockito.verify(editLog).logRefreshExternalTable(log.capture());
            Assertions.assertEquals(explicit, log.getValue().isInvalidateTableLookup());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void coldMasterJournalsDroppedTableForWarmFollower(int mode) throws Exception {
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        ExternalDatabase<?> master = Mockito.mock(ExternalDatabase.class);
        ExternalDatabase<?> follower = Mockito.mock(ExternalDatabase.class);
        ExternalTable stale = Mockito.mock(ExternalTable.class);
        CatalogMgr manager = Mockito.mock(CatalogMgr.class);
        ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(manager);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.doReturn(catalog).when(manager).getCatalog("catalog");
        Mockito.doReturn(catalog).when(manager).getCatalog(1L);
        Mockito.when(catalog.getId()).thenReturn(1L);
        Mockito.when(catalog.getLowerCaseTableNames()).thenReturn(mode);
        Mockito.doReturn(master).when(catalog).getDbNullable("db");
        Mockito.when(master.getFullName()).thenReturn("db");
        Mockito.when(master.getCatalog()).thenReturn(catalog);
        Mockito.doReturn(Optional.empty()).when(master).getTableForReplay("foo");
        Mockito.doReturn(Optional.of(follower)).when(catalog).getDbForReplay("db");
        Mockito.when(follower.getCatalog()).thenReturn(catalog);
        Mockito.doReturn(Optional.of(stale)).when(follower).getTableForReplay("foo");
        String localName = mode == 2 ? "Foo" : "foo";
        Mockito.when(stale.getName()).thenReturn(localName);
        Mockito.when(stale.getCatalog()).thenReturn(catalog);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            RefreshManager refresh = new RefreshManager();
            Assertions.assertThrows(DdlException.class, () ->
                    refresh.handleRefreshTable("catalog", "missing_db", "foo"));
            Mockito.verifyNoInteractions(editLog);

            refresh.handleRefreshTable("catalog", "db", "foo");
            refresh.handleRefreshTable("catalog", "db", "foo");
            Mockito.verify(master, Mockito.never()).getTableNullable(Mockito.anyString());
            Mockito.verify(master, Mockito.times(2)).invalidateTableLookup("foo");
            if (mode == 0) {
                Mockito.verify(caches, Mockito.times(2)).invalidateTableByNameOrWider(1L, "db", "foo");
            } else {
                Mockito.verify(master, Mockito.times(2)).invalidateTableLookupDependencies();
            }
            ArgumentCaptor<ExternalObjectLog> logs = ArgumentCaptor.forClass(ExternalObjectLog.class);
            Mockito.verify(editLog, Mockito.times(2)).logRefreshExternalTable(logs.capture());
            ExternalObjectLog log = GsonUtils.GSON.fromJson(
                    GsonUtils.GSON.toJson(logs.getValue()), ExternalObjectLog.class);
            Assertions.assertTrue(log.isInvalidateTableLookup());
            Assertions.assertEquals(1L, log.getCatalogId());
            Assertions.assertEquals("db", log.getDbName());
            Assertions.assertEquals("foo", log.getTableName());

            refresh.replayRefreshTable(log);
            Mockito.verify(follower).invalidateTableLookup(localName);
            Mockito.verify(caches).invalidateTableCache(stale);
            Mockito.verify(follower, Mockito.never()).getTableNullable(Mockito.anyString());
        }
    }

    @Test
    void explicitReplayRepairsBothHotAndColdLookupWithoutRemoteLoad() {
        for (boolean hot : new boolean[] {true, false}) {
            ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
            ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
            ExternalTable table = Mockito.mock(ExternalTable.class);
            CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
            ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
            Mockito.doReturn(catalog).when(catalogMgr).getCatalog(1L);
            Mockito.doReturn(Optional.of(db)).when(catalog).getDbForReplay("db");
            Mockito.doReturn(hot ? Optional.of(table) : Optional.empty()).when(db).getTableForReplay("Foo");
            Mockito.when(catalog.getId()).thenReturn(1L);
            Mockito.when(catalog.getName()).thenReturn("catalog");
            Mockito.when(catalog.getLowerCaseTableNames()).thenReturn(2);
            Mockito.when(db.getFullName()).thenReturn("db");
            Mockito.when(db.getCatalog()).thenReturn(catalog);
            Mockito.doCallRealMethod().when(db).invalidateTableLookupDependencies();
            Mockito.when(table.getName()).thenReturn("Foo");
            Mockito.when(table.getCatalog()).thenReturn(catalog);
            try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
                mocked.when(Env::getCurrentEnv).thenReturn(env);
                new RefreshManager().replayRefreshTable(
                        ExternalObjectLog.createForRefreshTable(1L, "db", "Foo", 10L, true));
                Mockito.verify(db).invalidateTableLookup("Foo");
                Mockito.verify(caches).invalidateDb(db);
                Mockito.verify(caches, Mockito.times(2)).invalidateRowCountCache(1L, 0L);
                Mockito.verify(db, Mockito.never()).getTableNullable(Mockito.anyString());
            }
        }
    }

    @Test
    void legacyRefreshRecordKeepsNarrowInvalidation() {
        ExternalObjectLog log = GsonUtils.GSON.fromJson(
                "{\"catalogId\":1,\"dbName\":\"db\",\"tableName\":\"t\"}", ExternalObjectLog.class);
        Assertions.assertFalse(log.isInvalidateTableLookup());
        Assertions.assertTrue(ExternalObjectLog.createForRefreshTable(1L, "db", "t", 3L, true)
                .isInvalidateTableLookup());
    }
}
