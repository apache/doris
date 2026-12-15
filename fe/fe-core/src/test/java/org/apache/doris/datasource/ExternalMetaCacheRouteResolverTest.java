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

import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.doris.RemoteDorisExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.iceberg.IcebergHMSExternalCatalog;
import org.apache.doris.datasource.maxcompute.MaxComputeExternalCatalog;
import org.apache.doris.datasource.metacache.ExternalMetaCache;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.datasource.metacache.MetaCacheEntryStats;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;

import com.google.common.util.concurrent.Uninterruptibles;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ExternalMetaCacheRouteResolverTest {

    @Test
    public void testEngineAliasCompatibility() {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        Assert.assertEquals("hive", metaCacheMgr.engine("hms").engine());
        Assert.assertEquals("doris", metaCacheMgr.engine("External_Doris").engine());
        Assert.assertEquals("maxcompute", metaCacheMgr.engine("max_compute").engine());
    }

    @Test
    public void testCatalogCachePropertiesRejectUnknownEngineEntryAndAliasNamespace() {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        Map<String, String> properties = new HashMap<>();
        HMSExternalCatalog catalog = new HMSExternalCatalog(
                1L, "hms", null, Collections.emptyMap(), "");

        properties.put("meta.cache.hvie.partition_values.capacity", "10");
        Assert.assertThrows(IllegalArgumentException.class,
                () -> metaCacheMgr.validateCatalogCacheProperties(catalog, properties));
        properties.clear();

        properties.put("meta.cache.hms.partition_values.capacity", "10");
        Assert.assertThrows(IllegalArgumentException.class,
                () -> metaCacheMgr.validateCatalogCacheProperties(catalog, properties));
        properties.clear();

        properties.put("meta.cache.hive.partiton_values.capacity", "10");
        Assert.assertThrows(IllegalArgumentException.class,
                () -> metaCacheMgr.validateCatalogCacheProperties(catalog, properties));
    }

    @Test
    public void testCatalogCachePropertiesRejectEngineNotRoutedByCatalogType() {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        Map<String, String> properties = Collections.singletonMap(
                "meta.cache.hive.partition_values.capacity", "10");
        PaimonExternalCatalog catalog = new PaimonExternalCatalog(
                1L, "paimon", null, Collections.emptyMap(), "");

        IllegalArgumentException exception = Assert.assertThrows(IllegalArgumentException.class,
                () -> metaCacheMgr.validateCatalogCacheProperties(catalog, properties));
        Assert.assertTrue(exception.getMessage().contains("not supported by catalog type"));
    }

    @Test
    public void testCatalogCachePropertyUpdateIgnoresPersistedLegacyKeys() {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        HMSExternalCatalog catalog = new HMSExternalCatalog(
                1L, "hms", null, Collections.emptyMap(), "");
        Map<String, String> persisted = new HashMap<>();
        // Legacy keys admitted by image/replay: a typo, an unknown engine namespace and an
        // option that is valid but stale relative to the update below.
        persisted.put("meta.cache.hive.partiton_values.capacity", "10");
        persisted.put("meta.cache.hvie.partition_values.capacity", "10");
        persisted.put("meta.cache.max-weight", "64MB");
        persisted.put("meta.cache.hive.partition_values.max-weight", "16MB");

        // The persisted map is not valid as a whole ...
        Assert.assertThrows(IllegalArgumentException.class,
                () -> metaCacheMgr.validateCatalogCacheProperties(catalog, persisted));
        // ... but runtime only honors the sane subset, so an unrelated ALTER passes ...
        metaCacheMgr.validateEffectiveCatalogCacheProperties(catalog, persisted);
        metaCacheMgr.validateCatalogCachePropertyUpdate(catalog, persisted,
                Collections.singletonMap("meta.cache.hive.partition_values.capacity", "20"));
        // ... while newly supplied keys stay strict, alone and against the honored hierarchy.
        Assert.assertThrows(IllegalArgumentException.class,
                () -> metaCacheMgr.validateCatalogCachePropertyUpdate(catalog, persisted,
                        Collections.singletonMap("meta.cache.hive.partiton_values.enable", "true")));
        Assert.assertThrows(IllegalArgumentException.class,
                () -> metaCacheMgr.validateCatalogCachePropertyUpdate(catalog, persisted,
                        Collections.singletonMap("meta.cache.hive.partition_values.max-weight", "128MB")));
    }

    @Test
    public void testPropertyNotificationToleratesUnknownEngineNamespace() {
        long catalogId = 15L;
        HMSExternalCatalog catalog = new HMSExternalCatalog(
                catalogId, "hms", null, Collections.emptyMap(), "");
        mockCurrentCatalog(catalogId, catalog);
        Map<String, String> replayedProperties = new HashMap<>();
        replayedProperties.put("meta.cache.hvie.partition_values.capacity", "10");
        replayedProperties.put("meta.cache.hive.partition_values.capacity", "10");

        // Edit-log replay publishes persisted properties without DDL validation; an unknown
        // legacy namespace must be ignored instead of aborting the replay.
        catalog.notifyPropertiesUpdated(replayedProperties);
    }

    @Test
    public void testLookupRepreparesCatalogRetiredByConcurrentPolicyChange() {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        long catalogId = 16L;
        HMSExternalCatalog catalog = new HMSExternalCatalog(
                catalogId, "hms", null, Collections.emptyMap(), "");
        mockCurrentCatalog(catalogId, catalog);
        ExternalMetaCache hive = metaCacheMgr.hive(catalogId);
        Assert.assertTrue(hive.isCatalogInitialized(catalogId));

        // A cache-policy ALTER retires the group after the caller captured the engine ...
        metaCacheMgr.removeCatalog(catalogId);
        Assert.assertFalse(hive.isCatalogInitialized(catalogId));

        // ... and the pending lookup re-prepares the catalog instead of failing.
        hive.checkCatalogInitialized(catalogId);
        Assert.assertTrue(hive.isCatalogInitialized(catalogId));
        metaCacheMgr.removeCatalog(catalogId);

        // A catalog that was really dropped is not re-created by a stale lookup.
        mockCurrentCatalog(catalogId, null);
        Assert.assertThrows(IllegalStateException.class, () -> hive.checkCatalogInitialized(catalogId));
        Assert.assertFalse(hive.isCatalogInitialized(catalogId));
    }

    @Test
    public void testRuntimePreparationIgnoresInvalidPersistedCacheProperties() {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        Map<String, String> properties = new HashMap<>();
        properties.put("meta.cache.max-weight", "1.5GB");
        properties.put("meta.cache.hive.partition_values.enable", "1");
        properties.put("meta.cache.hive.partiton_values.capacity", "10");

        metaCacheMgr.prepareCatalogByEngine(101L, "hive", properties);

        Assert.assertFalse(metaCacheMgr.getCatalogCacheStats(101L).isEmpty());
        metaCacheMgr.removeCatalog(101L);
    }

    @Test
    public void testRouteByCatalogType() {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);

        List<String> hmsEngines = metaCacheMgr.resolveCatalogEngineNamesForTest(
                new HMSExternalCatalog(1L, "hms", null, Collections.emptyMap(), ""), 1L);
        Assert.assertTrue(hmsEngines.contains("hive"));
        Assert.assertTrue(hmsEngines.contains("hudi"));
        Assert.assertTrue(hmsEngines.contains("iceberg"));
        Assert.assertTrue(hmsEngines.contains("paimon"));
        Assert.assertFalse(hmsEngines.contains("doris"));
        Assert.assertFalse(hmsEngines.contains("maxcompute"));
        Assert.assertFalse(hmsEngines.contains("default"));

        List<String> icebergEngines = metaCacheMgr.resolveCatalogEngineNamesForTest(
                new IcebergHMSExternalCatalog(2L, "iceberg", null, Collections.emptyMap(), ""), 2L);
        Assert.assertEquals(java.util.Collections.singletonList("iceberg"), icebergEngines);

        List<String> paimonEngines = metaCacheMgr.resolveCatalogEngineNamesForTest(
                new PaimonExternalCatalog(3L, "paimon", null, Collections.emptyMap(), ""), 3L);
        Assert.assertEquals(java.util.Collections.singletonList("paimon"), paimonEngines);

        List<String> maxComputeEngines = metaCacheMgr.resolveCatalogEngineNamesForTest(
                new MaxComputeExternalCatalog(4L, "maxcompute", null, Collections.emptyMap(), ""), 4L);
        Assert.assertEquals(java.util.Collections.singletonList("maxcompute"), maxComputeEngines);

        List<String> dorisEngines = metaCacheMgr.resolveCatalogEngineNamesForTest(
                new RemoteDorisExternalCatalog(5L, "doris", null, Collections.emptyMap(), ""), 5L);
        Assert.assertEquals(java.util.Collections.singletonList("doris"), dorisEngines);
    }

    @Test
    public void testMissingCatalogOnlyRoutesInitializedEngines() {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        long catalogId = 7L;

        metaCacheMgr.prepareCatalogByEngine(catalogId, "hive", java.util.Collections.emptyMap());

        List<String> engines = metaCacheMgr.resolveCatalogEngineNamesForTest(null, catalogId);
        Assert.assertTrue(engines.contains("hive"));
        Assert.assertFalse(engines.contains("iceberg"));
        Assert.assertFalse(engines.contains("paimon"));
    }

    @Test
    public void testPrepareCatalogByEngineSkipsMissingCatalog() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithCaches(hive);
        long catalogId = 10L;

        mockCurrentCatalog(catalogId, null);

        metaCacheMgr.prepareCatalog(catalogId);
        metaCacheMgr.prepareCatalogByEngine(catalogId, "hive");

        Assert.assertEquals(0, hive.initCatalogCalls);
    }

    @Test
    public void testPreparedEngineUsesLockFreeFastPath() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> true);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithCaches(hive);
        long catalogId = 12L;
        HMSExternalCatalog catalog = new HMSExternalCatalog(
                catalogId, "hms", null, Collections.emptyMap(), "");
        mockCurrentCatalog(catalogId, catalog);

        metaCacheMgr.prepareCatalogByEngine(catalogId, "hive");
        metaCacheMgr.prepareCatalogByEngine(catalogId, "hive");

        Assert.assertEquals(1, hive.initCatalogCalls);
    }

    @Test
    public void testCatalogRemovalFencesInFlightFirstInitialization() throws Exception {
        CountDownLatch initializationEntered = new CountDownLatch(1);
        CountDownLatch releaseInitialization = new CountDownLatch(1);
        BlockingRecordingExternalMetaCache hive = new BlockingRecordingExternalMetaCache(
                "hive", initializationEntered, releaseInitialization);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithCaches(hive);
        ExecutorService workers = Executors.newFixedThreadPool(2);
        long catalogId = 13L;
        Map<String, String> oldProperties = Collections.singletonMap("generation", "old");
        Map<String, String> newProperties = Collections.singletonMap("generation", "new");
        try {
            Future<?> initialization = workers.submit(
                    () -> metaCacheMgr.prepareCatalogByEngine(catalogId, "hive", oldProperties));
            Assert.assertTrue(initializationEntered.await(3L, TimeUnit.SECONDS));

            CountDownLatch removalStarted = new CountDownLatch(1);
            Future<?> removal = workers.submit(() -> {
                removalStarted.countDown();
                metaCacheMgr.removeCatalogByEngine(catalogId, "hive");
            });
            Assert.assertTrue(removalStarted.await(3L, TimeUnit.SECONDS));
            Assert.assertFalse("removal must wait for the property snapshot publication", removal.isDone());

            releaseInitialization.countDown();
            initialization.get(3L, TimeUnit.SECONDS);
            removal.get(3L, TimeUnit.SECONDS);
            Assert.assertFalse(hive.isCatalogInitialized(catalogId));

            metaCacheMgr.prepareCatalogByEngine(catalogId, "hive", newProperties);
            Assert.assertEquals("new", hive.lastCatalogProperties.get("generation"));
            Assert.assertTrue(hive.isCatalogInitialized(catalogId));
        } finally {
            releaseInitialization.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    public void testRollbackRetiresGroupInitializedFromRejectedCandidate() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        long catalogId = 14L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);
        Map<String, String> oldProperties = Collections.singletonMap("generation", "old");
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch allowLoadToFinish = new CountDownLatch(1);
        ExternalRowCountCache.RowCountCacheLoader loader = new ExternalRowCountCache.RowCountCacheLoader() {
            @Override
            protected Optional<Long> doLoad(ExternalRowCountCache.RowCountKey rowCountKey) {
                loadStarted.countDown();
                Assert.assertTrue(Uninterruptibles.awaitUninterruptibly(
                        allowLoadToFinish, 30, TimeUnit.SECONDS));
                return Optional.of(100L);
            }
        };
        ExecutorService loaderExecutor = Executors.newSingleThreadExecutor();
        metaCacheMgr.replaceRowCountCacheForTest(new ExternalRowCountCache(loaderExecutor, null, loader));
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<Long> load = caller.submit(
                    () -> metaCacheMgr.getRowCountCache().getCachedRowCount(catalogId, 2L, 3L, false));
            Assert.assertTrue(loadStarted.await(30, TimeUnit.SECONDS));

            metaCacheMgr.rollbackCatalogProperties(catalog, oldProperties);
            allowLoadToFinish.countDown();

            Assert.assertEquals(TableIf.UNKNOWN_ROW_COUNT, (long) load.get(30, TimeUnit.SECONDS));
            Assert.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                    metaCacheMgr.getRowCountCache().getCachedRowCountIfPresent(catalogId, 2L, 3L));
            Mockito.verify(catalog).rollBackCatalogProps(oldProperties);
            Mockito.verify(catalog).resetToUninitialized(false);
            Assert.assertFalse(hive.isCatalogInitialized(catalogId));
            Assert.assertEquals(1, hive.invalidateCatalogCalls);
        } finally {
            allowLoadToFinish.countDown();
            caller.shutdownNow();
            loaderExecutor.shutdownNow();
        }
    }

    @Test
    public void testGetSchemaCacheValueReturnsEmptyWhenCatalogMissing() throws Exception {
        MissingCatalogSchemaExternalMetaCache schemaCache = new MissingCatalogSchemaExternalMetaCache("default");
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithCaches(schemaCache);
        long catalogId = 11L;

        mockCurrentCatalog(catalogId, null);

        TestingExternalTable table = new TestingExternalTable(catalogId, "default");
        Assert.assertFalse(metaCacheMgr.getSchemaCacheValue(
                table, new SchemaCacheKey(table.getOrBuildNameMapping())).isPresent());
        Assert.assertEquals(1, schemaCache.entryCalls);
    }

    @Test
    public void testLifecycleRoutingOnlyTouchesSupportedEngine() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache paimon = new RecordingExternalMetaCache(
                "paimon", Collections.emptyList(),
                catalog -> catalog instanceof HMSExternalCatalog || catalog instanceof PaimonExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithCaches(hive, hudi, iceberg, paimon);
        long catalogId = 8L;

        HMSExternalCatalog catalog = new HMSExternalCatalog(
                catalogId, "hms", null, Collections.singletonMap("k", "v"), "");
        mockCurrentCatalog(catalogId, catalog);

        metaCacheMgr.prepareCatalog(catalogId);
        metaCacheMgr.invalidateCatalog(catalogId);
        metaCacheMgr.invalidateDb(catalogId, "db1");
        metaCacheMgr.invalidateTable(catalogId, "db1", "tbl1");
        metaCacheMgr.invalidatePartitions(catalogId, "db1", "tbl1", Collections.singletonList("p=1"));
        metaCacheMgr.removeCatalog(catalogId);

        Assert.assertEquals(1, hive.initCatalogCalls);
        Assert.assertEquals(1, hive.invalidateCatalogEntriesCalls);
        Assert.assertEquals(1, hive.invalidateDbCalls);
        Assert.assertEquals(1, hive.invalidateTableCalls);
        Assert.assertEquals(1, hive.invalidatePartitionsCalls);
        Assert.assertEquals(1, hive.invalidateCatalogCalls);

        Assert.assertEquals(1, hudi.initCatalogCalls);
        Assert.assertEquals(1, hudi.invalidateCatalogEntriesCalls);
        Assert.assertEquals(1, hudi.invalidateDbCalls);
        Assert.assertEquals(1, hudi.invalidateTableCalls);
        Assert.assertEquals(1, hudi.invalidatePartitionsCalls);
        Assert.assertEquals(1, hudi.invalidateCatalogCalls);

        Assert.assertEquals(1, iceberg.initCatalogCalls);
        Assert.assertEquals(1, iceberg.invalidateCatalogEntriesCalls);
        Assert.assertEquals(1, iceberg.invalidateDbCalls);
        Assert.assertEquals(1, iceberg.invalidateTableCalls);
        Assert.assertEquals(1, iceberg.invalidatePartitionsCalls);
        Assert.assertEquals(1, iceberg.invalidateCatalogCalls);

        Assert.assertEquals(1, paimon.initCatalogCalls);
        Assert.assertEquals(1, paimon.invalidateCatalogEntriesCalls);
        Assert.assertEquals(1, paimon.invalidateDbCalls);
        Assert.assertEquals(1, paimon.invalidateTableCalls);
        Assert.assertEquals(1, paimon.invalidatePartitionsCalls);
        Assert.assertEquals(1, paimon.invalidateCatalogCalls);
    }

    @Test
    public void testMissingCatalogLifecycleOnlyTouchesInitializedEngine() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache paimon = new RecordingExternalMetaCache(
                "paimon", Collections.emptyList(), catalog -> catalog instanceof PaimonExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithCaches(hive, paimon);
        long catalogId = 9L;

        hive.initializedCatalogIds.add(catalogId);
        mockCurrentCatalog(catalogId, null);

        metaCacheMgr.invalidateCatalog(catalogId);
        metaCacheMgr.invalidateDb(catalogId, "db1");
        metaCacheMgr.invalidateTable(catalogId, "db1", "tbl1");
        metaCacheMgr.invalidatePartitions(catalogId, "db1", "tbl1", Collections.singletonList("p=1"));
        metaCacheMgr.removeCatalog(catalogId);

        Assert.assertEquals(1, hive.invalidateCatalogEntriesCalls);
        Assert.assertEquals(1, hive.invalidateDbCalls);
        Assert.assertEquals(1, hive.invalidateTableCalls);
        Assert.assertEquals(1, hive.invalidatePartitionsCalls);
        Assert.assertEquals(1, hive.invalidateCatalogCalls);

        Assert.assertEquals(0, paimon.invalidateCatalogEntriesCalls);
        Assert.assertEquals(0, paimon.invalidateDbCalls);
        Assert.assertEquals(0, paimon.invalidateTableCalls);
        Assert.assertEquals(0, paimon.invalidatePartitionsCalls);
        Assert.assertEquals(0, paimon.invalidateCatalogCalls);
    }

    @Test
    public void testEngineSpecificTableInvalidationAlsoFencesRowCount() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithCaches(hive);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);
        long catalogId = 17L;
        long dbId = 18L;
        long tableId = 19L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.of(db));
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.doReturn(Optional.of(table)).when(db).getTableForReplay("tbl1");
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getDb()).thenReturn(db);
        Mockito.when(table.getId()).thenReturn(tableId);
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);

        metaCacheMgr.invalidateTableByEngine(catalogId, "hive", "db1", "tbl1");

        Assert.assertEquals(1, hive.invalidateTableCalls);
        Mockito.verify(rowCountCache, Mockito.times(2)).invalidateTable(catalogId, dbId, tableId);
    }

    @Test
    public void testDatabaseInvalidationCanPreserveSingleBulkRowCountOwner() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);
        long catalogId = 20L;
        long dbId = 21L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);
        hudi.initializedCatalogIds.add(catalogId);
        iceberg.initializedCatalogIds.add(catalogId);

        metaCacheMgr.invalidateDb(catalogId, dbId, "db1", false);

        Assert.assertEquals(1, hive.invalidateDbCalls);
        Assert.assertEquals(1, hudi.invalidateDbCalls);
        Assert.assertEquals(1, iceberg.invalidateDbCalls);
        Mockito.verifyNoInteractions(rowCountCache);
    }

    @Test
    public void testOperationalContextChangeFencesRowCountForEvictedDatabases() {
        long catalogId = 24L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        mockCurrentCatalog(catalogId, catalog);
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);

        metaCacheMgr.onCatalogOperationalContextChanged(catalogId);

        Mockito.verify(rowCountCache).invalidateCatalog(catalogId);
    }

    @Test
    public void testPermanentCatalogRemovalReleasesRowCountGenerationButRenameDoesNot() {
        long catalogId = 29L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        mockCurrentCatalog(catalogId, catalog);
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);

        metaCacheMgr.removeCatalog(catalogId);
        Mockito.verify(rowCountCache, Mockito.never()).releaseCatalog(catalogId);
        metaCacheMgr.removeCatalogPermanently(catalogId);
        Mockito.verify(rowCountCache).releaseCatalog(catalogId);
    }

    @Test
    public void testRollbackRetiresEngineCachesWhenResetCleanupThrows() throws Exception {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);
        long catalogId = 25L;
        HMSExternalCatalog catalog = Mockito.spy(
                new HMSExternalCatalog(catalogId, "hms", null, Collections.emptyMap(), ""));
        mockCurrentCatalog(catalogId, catalog);
        ExternalMetaCache hive = metaCacheMgr.hive(catalogId);
        Assert.assertTrue(hive.isCatalogInitialized(catalogId));
        Mockito.doThrow(new RuntimeException("close failed")).when(catalog).resetToUninitialized(false);

        Assert.assertThrows(RuntimeException.class,
                () -> metaCacheMgr.rollbackCatalogProperties(catalog, Collections.emptyMap()));

        Assert.assertFalse(hive.isCatalogInitialized(catalogId));
        Mockito.verify(rowCountCache).invalidateCatalog(catalogId);
    }

    @Test
    public void testNameBasedInvalidationWidensToCanonicalDatabaseWhenTableCold() throws Exception {
        long catalogId = 26L;
        long dbId = 27L;
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog) {
            @Override
            public void invalidateDb(long id, String name) {
                // Observe the opening fence while routed invalidation is still running.
                Mockito.verify(rowCountCache, Mockito.times(2)).invalidateDb(catalogId, dbId);
                super.invalidateDb(id, name);
            }
        };
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);
        HMSExternalCatalog catalog = Mockito.spy(
                new HMSExternalCatalog(catalogId, "hms", null, Collections.emptyMap(), ""));
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.when(db.getFullName()).thenReturn("MixedDb");
        Mockito.doReturn(Optional.empty()).when(db).getTableForReplay("mixedtbl");
        Mockito.doReturn(Optional.of(db)).when(catalog).getDbForReplay("mixeddb");
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);
        hudi.initializedCatalogIds.add(catalogId);
        iceberg.initializedCatalogIds.add(catalogId);

        metaCacheMgr.invalidateTableByNameOrWider(catalogId, "mixeddb", "mixedtbl");

        Assert.assertEquals(1, hive.invalidateDbCalls);
        Mockito.verify(rowCountCache, Mockito.times(3)).invalidateDb(catalogId, dbId);
    }

    @Test
    public void testTypedTableInvalidationFencesBeforeEngineEviction() throws Exception {
        long catalogId = 90L;
        long dbId = 91L;
        long tableId = 92L;
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog) {
            @Override
            public void invalidateTable(long id, String dbName, String tableName) {
                Mockito.verify(rowCountCache).invalidateTable(catalogId, dbId, tableId);
                super.invalidateTable(id, dbName, tableName);
            }
        };
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr cacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        cacheMgr.replaceRowCountCacheForTest(rowCountCache);
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getName()).thenReturn("hms");
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.when(db.getFullName()).thenReturn("db");
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getDb()).thenReturn(db);
        Mockito.when(table.getId()).thenReturn(tableId);
        Mockito.when(table.getDbName()).thenReturn("db");
        Mockito.when(table.getName()).thenReturn("tbl");
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);

        cacheMgr.invalidateTableCache(table);

        Assert.assertEquals(1, hive.invalidateTableCalls);
        Mockito.verify(rowCountCache, Mockito.times(2)).invalidateTable(catalogId, dbId, tableId);
    }

    @Test
    public void testExplicitDatabaseInvalidationFencesBeforeEngineEviction() throws Exception {
        long catalogId = 93L;
        long dbId = 94L;
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog) {
            @Override
            public void invalidateDb(long id, String name) {
                Mockito.verify(rowCountCache).invalidateDb(catalogId, dbId);
                super.invalidateDb(id, name);
            }
        };
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr cacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        cacheMgr.replaceRowCountCacheForTest(rowCountCache);
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);

        cacheMgr.invalidateDb(catalogId, dbId, "db");

        Assert.assertEquals(1, hive.invalidateDbCalls);
        Mockito.verify(rowCountCache, Mockito.times(2)).invalidateDb(catalogId, dbId);
    }

    @Test
    public void testCatalogInvalidationFencesBeforeEngineEviction() throws Exception {
        long catalogId = 98L;
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog) {
            @Override
            public void invalidateCatalogEntries(long id) {
                Mockito.verify(rowCountCache).invalidateCatalog(catalogId);
                super.invalidateCatalogEntries(id);
            }
        };
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr cacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        cacheMgr.replaceRowCountCacheForTest(rowCountCache);
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);

        cacheMgr.invalidateCatalog(catalogId);

        Assert.assertEquals(1, hive.invalidateCatalogEntriesCalls);
        Mockito.verify(rowCountCache, Mockito.times(2)).invalidateCatalog(catalogId);
    }

    @Test
    public void testEngineSpecificTableInvalidationFencesBeforeEviction() throws Exception {
        long catalogId = 95L;
        long dbId = 96L;
        long tableId = 97L;
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog) {
            @Override
            public void invalidateTable(long id, String dbName, String tableName) {
                Mockito.verify(rowCountCache).invalidateTable(catalogId, dbId, tableId);
                super.invalidateTable(id, dbName, tableName);
            }
        };
        ExternalMetaCacheMgr cacheMgr = newManagerWithCaches(hive);
        cacheMgr.replaceRowCountCacheForTest(rowCountCache);
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.doReturn(Optional.of(db)).when(catalog).getDbForReplay("db");
        Mockito.doReturn(Optional.of(table)).when(db).getTableForReplay("tbl");
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getDb()).thenReturn(db);
        Mockito.when(table.getId()).thenReturn(tableId);
        Mockito.when(db.getId()).thenReturn(dbId);
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);

        cacheMgr.invalidateTableByEngine(catalogId, "hive", "db", "tbl");

        Assert.assertEquals(1, hive.invalidateTableCalls);
        Mockito.verify(rowCountCache, Mockito.times(2)).invalidateTable(catalogId, dbId, tableId);
    }

    @Test
    public void testColdKnownDatabaseTableRoutesDoNotFenceUnrelatedCounts() throws Exception {
        long catalogId = 101L;
        long dbId = 102L;
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr cacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        cacheMgr.replaceRowCountCacheForTest(rowCountCache);
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        Mockito.doReturn(Optional.empty()).when(catalog).getDbForReplay("cold_db");
        Mockito.when(catalog.getDbIdentityForReplay("cold_db", 0L))
                .thenReturn(Optional.of(Pair.of("ColdDb", dbId)));
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);

        cacheMgr.invalidateTable(catalogId, "cold_db", "tbl");
        cacheMgr.invalidateTableByEngine(catalogId, "hive", "cold_db", "tbl");
        cacheMgr.invalidatePartitions(catalogId, "cold_db", "tbl", Collections.singletonList("p"));

        Mockito.verify(rowCountCache, Mockito.times(6)).invalidateDb(catalogId, dbId);
        Mockito.verify(rowCountCache, Mockito.never()).invalidateCatalog(catalogId);
    }

    @Test
    public void testNameBasedInvalidationWidensToCatalogWhenDatabaseCold() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);
        long catalogId = 28L;
        HMSExternalCatalog catalog = Mockito.spy(
                new HMSExternalCatalog(catalogId, "hms", null, Collections.emptyMap(), ""));
        Mockito.doReturn(Optional.empty()).when(catalog).getDbForReplay("colddb");
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);
        hudi.initializedCatalogIds.add(catalogId);
        iceberg.initializedCatalogIds.add(catalogId);

        metaCacheMgr.invalidateTableByNameOrWider(catalogId, "colddb", "tbl");

        Assert.assertEquals(1, hive.invalidateCatalogEntriesCalls);
        Mockito.verify(rowCountCache, Mockito.times(3)).invalidateCatalog(catalogId);
    }

    @Test
    public void testNameBasedInvalidationUsesKnownColdDatabaseIdentity() throws Exception {
        RecordingExternalMetaCache hive = new RecordingExternalMetaCache(
                "hive", Collections.singletonList("hms"), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache hudi = new RecordingExternalMetaCache(
                "hudi", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        RecordingExternalMetaCache iceberg = new RecordingExternalMetaCache(
                "iceberg", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        ExternalMetaCacheMgr metaCacheMgr = newManagerWithHmsCaches(hive, hudi, iceberg);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);
        long catalogId = 29L;
        long dbId = 30L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        Mockito.when(catalog.getDbForReplay("coldDb")).thenReturn(Optional.empty());
        Mockito.when(catalog.getDbIdentityForReplay("coldDb", 0L))
                .thenReturn(Optional.of(org.apache.doris.common.Pair.of("CanonicalDb", dbId)));
        mockCurrentCatalog(catalogId, catalog);
        hive.initializedCatalogIds.add(catalogId);
        hudi.initializedCatalogIds.add(catalogId);
        iceberg.initializedCatalogIds.add(catalogId);

        metaCacheMgr.invalidateTableByNameOrWider(catalogId, "coldDb", "tbl");
        metaCacheMgr.invalidateRowCountCache(catalogId, "coldDb", "tbl");

        Assert.assertEquals(1, hive.invalidateDbCalls);
        Assert.assertEquals(0, hive.invalidateCatalogEntriesCalls);
        Mockito.verify(rowCountCache, Mockito.times(4)).invalidateDb(catalogId, dbId);
        Mockito.verify(rowCountCache, Mockito.never()).invalidateCatalog(catalogId);
    }

    @Test
    public void testNameBasedRowCountFenceUsesRetainedColdTableIdentity() {
        long catalogId = 22L;
        long dbId = 23L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.of(db));
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.doReturn(Optional.empty()).when(db).getTableForReplay("tbl1");
        Mockito.when(db.getTableIdForReplay("tbl1")).thenReturn(java.util.OptionalLong.of(24L));
        mockCurrentCatalog(catalogId, catalog);

        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);

        metaCacheMgr.invalidateRowCountCache(catalogId, "db1", "tbl1");

        Mockito.verify(rowCountCache).invalidateTable(catalogId, dbId, 24L);
        Mockito.verify(rowCountCache, Mockito.never()).invalidateDb(catalogId, dbId);
    }

    @Test
    public void testNameBasedRowCountFenceWidensWhenColdTableNameIsLost() {
        long catalogId = 22L;
        long dbId = 23L;
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        ExternalDatabase<?> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(catalog.getDbForReplay("db1")).thenReturn(Optional.of(db));
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.doReturn(Optional.empty()).when(db).getTableForReplay("tbl1");
        mockCurrentCatalog(catalogId, catalog);

        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        ExternalRowCountCache rowCountCache = Mockito.mock(ExternalRowCountCache.class);
        metaCacheMgr.replaceRowCountCacheForTest(rowCountCache);

        metaCacheMgr.invalidateRowCountCache(catalogId, "db1", "tbl1");

        Mockito.verify(rowCountCache).invalidateDb(catalogId, dbId);
    }

    private ExternalMetaCacheMgr newManagerWithHmsCaches(RecordingExternalMetaCache hive,
            RecordingExternalMetaCache hudi, RecordingExternalMetaCache iceberg) throws Exception {
        RecordingExternalMetaCache paimon = new RecordingExternalMetaCache(
                "paimon", Collections.emptyList(), catalog -> catalog instanceof HMSExternalCatalog);
        return newManagerWithCaches(hive, hudi, iceberg, paimon);
    }

    @SuppressWarnings("unchecked")
    private ExternalMetaCacheMgr newManagerWithCaches(RecordingExternalMetaCache... caches) throws Exception {
        ExternalMetaCacheMgr metaCacheMgr = new ExternalMetaCacheMgr(true);
        metaCacheMgr.replaceEngineCachesForTest(java.util.Arrays.asList(caches));
        return metaCacheMgr;
    }

    private void mockCurrentCatalog(long catalogId,
            CatalogIf<? extends DatabaseIf<? extends TableIf>> catalog) {
        CatalogMgr catalogMgr = new CatalogMgr();
        if (catalog != null) {
            catalogMgr.getIdToCatalog().put(catalogId, catalog);
        }
        Env env = new TestingEnv(catalogMgr);
        new MockUp<Env>() {
            @Mock
            Env getCurrentEnv() {
                return env;
            }
        };
    }

    private static final class TestingEnv extends Env {
        private final CatalogMgr catalogMgr;

        private TestingEnv(CatalogMgr catalogMgr) {
            super(true);
            this.catalogMgr = catalogMgr;
        }

        @Override
        public CatalogMgr getCatalogMgr() {
            return catalogMgr;
        }
    }

    private static final class TestingExternalTable extends ExternalTable {
        private final String metaCacheEngine;

        private TestingExternalTable(long catalogId, String metaCacheEngine) {
            this.metaCacheEngine = metaCacheEngine;
            this.catalog = new HMSExternalCatalog(catalogId, "hms", null, Collections.emptyMap(), "");
            this.dbName = "db1";
            this.name = "tbl1";
            this.remoteName = "remote_tbl1";
            this.nameMapping = new NameMapping(catalogId, "db1", "tbl1", "remote_db1", "remote_tbl1");
        }

        @Override
        public String getMetaCacheEngine() {
            return metaCacheEngine;
        }
    }

    private static class RecordingExternalMetaCache implements ExternalMetaCache {
        private final String engine;
        private final List<String> aliases;
        private final Set<Long> initializedCatalogIds = ConcurrentHashMap.newKeySet();

        private int initCatalogCalls;
        private int invalidateCatalogCalls;
        private int invalidateCatalogEntriesCalls;
        private int invalidateDbCalls;
        private int invalidateTableCalls;
        private int invalidatePartitionsCalls;

        private RecordingExternalMetaCache(String engine, List<String> aliases,
                java.util.function.Predicate<CatalogIf<?>> ignoredPredicate) {
            this.engine = engine;
            this.aliases = aliases;
        }

        @Override
        public String engine() {
            return engine;
        }

        @Override
        public List<String> aliases() {
            return aliases;
        }

        @Override
        public void initCatalog(long catalogId, Map<String, String> catalogProperties) {
            initializedCatalogIds.add(catalogId);
            initCatalogCalls++;
        }

        @Override
        public <K, V> MetaCacheEntry<K, V> entry(
                long catalogId, String entryName, Class<K> keyType, Class<V> valueType) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void checkCatalogInitialized(long catalogId) {
            if (!isCatalogInitialized(catalogId)) {
                throw new IllegalStateException("catalog " + catalogId + " is not initialized");
            }
        }

        @Override
        public boolean isCatalogInitialized(long catalogId) {
            return initializedCatalogIds.contains(catalogId);
        }

        @Override
        public void invalidateCatalog(long catalogId) {
            initializedCatalogIds.remove(catalogId);
            invalidateCatalogCalls++;
        }

        @Override
        public void invalidateCatalogEntries(long catalogId) {
            invalidateCatalogEntriesCalls++;
        }

        @Override
        public void invalidateDb(long catalogId, String dbName) {
            invalidateDbCalls++;
        }

        @Override
        public void invalidateTable(long catalogId, String dbName, String tableName) {
            invalidateTableCalls++;
        }

        @Override
        public void invalidatePartitions(long catalogId, String dbName, String tableName, List<String> partitions) {
            invalidatePartitionsCalls++;
        }

        @Override
        public Map<String, MetaCacheEntryStats> stats(long catalogId) {
            return Collections.emptyMap();
        }

        @Override
        public void close() {
        }
    }

    private static final class MissingCatalogSchemaExternalMetaCache extends RecordingExternalMetaCache {
        private int entryCalls;

        private MissingCatalogSchemaExternalMetaCache(String engine) {
            super(engine, Collections.emptyList(), catalog -> true);
        }

        @Override
        public <K, V> MetaCacheEntry<K, V> entry(long catalogId, String entryName, Class<K> keyType, Class<V> valueType) {
            entryCalls++;
            throw new IllegalStateException("catalog " + catalogId + " is not initialized");
        }
    }

    private static final class BlockingRecordingExternalMetaCache extends RecordingExternalMetaCache {
        private final CountDownLatch initializationEntered;
        private final CountDownLatch releaseInitialization;
        private final AtomicBoolean blockNextInitialization = new AtomicBoolean(true);
        private Map<String, String> lastCatalogProperties = Collections.emptyMap();

        private BlockingRecordingExternalMetaCache(String engine,
                CountDownLatch initializationEntered, CountDownLatch releaseInitialization) {
            super(engine, Collections.emptyList(), catalog -> true);
            this.initializationEntered = initializationEntered;
            this.releaseInitialization = releaseInitialization;
        }

        @Override
        public void initCatalog(long catalogId, Map<String, String> catalogProperties) {
            if (blockNextInitialization.compareAndSet(true, false)) {
                initializationEntered.countDown();
                try {
                    if (!releaseInitialization.await(3L, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting to publish catalog initialization");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            lastCatalogProperties = new HashMap<>(catalogProperties);
            super.initCatalog(catalogId, catalogProperties);
        }
    }
}
