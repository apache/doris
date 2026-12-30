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

package org.apache.doris.datasource.hive;

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.backup.Status;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.CatalogProperty;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.SplitScanContext;
import org.apache.doris.datasource.metacache.EstimatorCalibrationAssertions;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.datasource.metacache.MetaCacheSizeEstimate;
import org.apache.doris.fs.DirectoryLister;
import org.apache.doris.fs.FileSystemDirectoryLister;
import org.apache.doris.fs.TransactionScopeCachingDirectoryListerFactory;
import org.apache.doris.fs.remote.RemoteFile;
import org.apache.doris.fs.remote.RemoteFileSystem;

import com.google.common.collect.HashBiMap;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class HiveMetaStoreCacheTest {

    @Test
    public void testBatchGlobalFileCacheDoesNotReuseAnotherCatalogListingPolicy() throws Exception {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonFixedThreadPool(1, 1, "refresh", 1, false);
        ThreadPoolExecutor listExecutor = ThreadPoolManager.newDaemonFixedThreadPool(1, 1, "file", 1, false);
        Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
        CatalogMgr catalogs = env.getCatalogMgr();
        RemoteFileSystem fs = Mockito.mock(RemoteFileSystem.class);
        String location = "hdfs://warehouse/shared";
        Mockito.when(env.getExtMetaCacheMgr().getFsCache().getRemoteFileSystem(Mockito.any())).thenReturn(fs);
        Mockito.when(fs.listFiles(Mockito.eq(location), Mockito.anyBoolean(), Mockito.anyList(),
                Mockito.any(Runnable.class))).thenAnswer(invocation -> {
                    boolean recursive = invocation.getArgument(1);
                    List<RemoteFile> files = invocation.getArgument(2);
                    files.add(new RemoteFile(new Path(location + (recursive ? "/recursive.parquet" : "/flat.parquet")),
                            false, 100, 100, 0, null));
                    return Status.OK;
                });
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            HiveExternalMetaCache cache = new HiveExternalMetaCache(executor, listExecutor);
            DirectoryLister shared = new TransactionScopeCachingDirectoryListerFactory(100)
                    .get(new FileSystemDirectoryLister());
            for (long id = 1; id <= 2; id++) {
                HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
                Mockito.when(catalog.getName()).thenReturn("catalog" + id);
                Mockito.when(catalog.getProperties()).thenReturn(Collections.singletonMap(
                        "hive.recursive_directories", Boolean.toString(id == 1)));
                CatalogProperty property = new CatalogProperty(null, Collections.emptyMap());
                Mockito.when(catalog.getCatalogProperty()).thenReturn(property);
                Mockito.doReturn(catalog).when(catalogs).getCatalog(id);
                cache.initCatalog(id, new HashMap<>());
                HivePartition partition = new HivePartition(NameMapping.createForTest(id, "db", "table"), false,
                        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat", location,
                        Collections.singletonList("1"), Collections.emptyMap());
                List<HiveExternalMetaCache.FileCacheValue> files = cache.getFilesByPartitions(
                        Collections.singletonList(partition), true, shared, null, new SplitScanContext());
                Assertions.assertEquals(1, files.get(0).getFiles().size());
                Assertions.assertEquals(location + (id == 1 ? "/recursive.parquet" : "/flat.parquet"),
                        files.get(0).getFiles().get(0).getPath().getNormalizedLocation());
            }
            Mockito.verify(fs).listFiles(Mockito.eq(location), Mockito.eq(true), Mockito.anyList(),
                    Mockito.any(Runnable.class));
            Mockito.verify(fs).listFiles(Mockito.eq(location), Mockito.eq(false), Mockito.anyList(),
                    Mockito.any(Runnable.class));
        } finally {
            executor.shutdownNow();
            listExecutor.shutdownNow();
        }
    }

    @Test
    public void testPartitionValueWeightScalesLinearlyToOneHundredThousandPartitions() {
        HiveExternalMetaCache.PartitionValueCacheKey key = new HiveExternalMetaCache.PartitionValueCacheKey(
                NameMapping.createForTest("db", "tbl"), Collections.singletonList(Type.STRING));
        long base = partitionValueWeight(key, 0);
        long oneThousand = partitionValueWeight(key, 1_000);
        long tenThousand = partitionValueWeight(key, 10_000);
        long oneHundredThousand = partitionValueWeight(key, 100_000);

        long oneThousandPayload = oneThousand - base;
        Assertions.assertTrue(oneThousandPayload > 0L);
        Assertions.assertEquals(oneThousandPayload * 10L, tenThousand - base);
        Assertions.assertEquals(oneThousandPayload * 100L, oneHundredThousand - base);
    }

    @Test
    public void testGenerationAdvancesAfterFileInvalidation() throws Exception {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "refresh", 1, false);
        ThreadPoolExecutor listExecutor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "file", 1, false);
        try {
            HiveExternalMetaCache cache = new HiveExternalMetaCache(executor, listExecutor);
            cache.initCatalog(0, new HashMap<>());
            MetaCacheEntry<HiveExternalMetaCache.FileCacheKey, HiveExternalMetaCache.FileCacheValue> fileCache =
                    cache.entry(0, HiveExternalMetaCache.ENTRY_FILE,
                            HiveExternalMetaCache.FileCacheKey.class,
                            HiveExternalMetaCache.FileCacheValue.class);
            HiveExternalMetaCache.FileCacheKey fileCacheKey =
                    Mockito.mock(HiveExternalMetaCache.FileCacheKey.class);
            CountDownLatch invalidationEntered = new CountDownLatch(1);
            CountDownLatch allowInvalidation = new CountDownLatch(1);
            Mockito.when(fileCacheKey.isSameTable(Mockito.anyLong())).thenAnswer(invocation -> {
                invalidationEntered.countDown();
                Assertions.assertTrue(allowInvalidation.await(10, TimeUnit.SECONDS));
                Assertions.assertEquals(0L, cache.getFileCacheInvalidationGeneration(0L));
                return true;
            });
            fileCache.put(fileCacheKey, new HiveExternalMetaCache.FileCacheValue());

            CompletableFuture<Void> invalidation = CompletableFuture.runAsync(
                    () -> cache.invalidateTable(0L, "db", "table"));
            Assertions.assertTrue(invalidationEntered.await(10, TimeUnit.SECONDS));
            Assertions.assertEquals(0L, cache.getFileCacheInvalidationGeneration(0L));
            allowInvalidation.countDown();
            invalidation.get(10, TimeUnit.SECONDS);

            Assertions.assertNull(fileCache.getIfPresent(fileCacheKey));
            Assertions.assertEquals(1L, cache.getFileCacheInvalidationGeneration(0L));
            Mockito.verify(fileCacheKey).isSameTable(Util.genIdByName("db", "table"));
        } finally {
            executor.shutdownNow();
            listExecutor.shutdownNow();
        }
    }

    @Test
    public void testRefreshTableWithSharedPartitionLocation() {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "refresh", 1, false);
        ThreadPoolExecutor listExecutor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "file", 1, false);
        try {
            HiveExternalMetaCache cache = new HiveExternalMetaCache(executor, listExecutor);
            cache.initCatalog(0, new HashMap<>());
            MetaCacheEntry<HiveExternalMetaCache.FileCacheKey, HiveExternalMetaCache.FileCacheValue> fileCache =
                    cache.entry(0, HiveExternalMetaCache.ENTRY_FILE,
                            HiveExternalMetaCache.FileCacheKey.class,
                            HiveExternalMetaCache.FileCacheValue.class);

            String location = "/warehouse/shared/p=p1";
            List<String> values = Collections.singletonList("p1");
            HiveExternalMetaCache.FileCacheKey keyA = new HiveExternalMetaCache.FileCacheKey(
                    0, Util.genIdByName("db", "a"), location, "parquet", values);
            HiveExternalMetaCache.FileCacheKey keyB = new HiveExternalMetaCache.FileCacheKey(
                    0, Util.genIdByName("db", "b"), location, "parquet", values);
            HiveExternalMetaCache.FileCacheValue oldFiles = new HiveExternalMetaCache.FileCacheValue();
            fileCache.put(keyA, oldFiles);

            // b must list the directory after its write instead of reusing a's old file list.
            Assertions.assertNull(fileCache.getIfPresent(keyB));
            HiveExternalMetaCache.FileCacheValue newFiles = new HiveExternalMetaCache.FileCacheValue();
            fileCache.put(keyB, newFiles);
            Assertions.assertSame(oldFiles, fileCache.getIfPresent(keyA));
            Assertions.assertSame(newFiles, fileCache.getIfPresent(keyB));

            cache.invalidateTable(0, "db", "b");
            Assertions.assertNull(fileCache.getIfPresent(keyB));
            Assertions.assertSame(oldFiles, fileCache.getIfPresent(keyA));
        } finally {
            executor.shutdownNow();
            listExecutor.shutdownNow();
        }
    }

    @Test
    public void testInvalidateTableCache() {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "refresh", 1, false);
        ThreadPoolExecutor listExecutor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "file", 1, false);

        HiveExternalMetaCache hiveMetaStoreCache = new HiveExternalMetaCache(executor, listExecutor);
        hiveMetaStoreCache.initCatalog(0, new HashMap<>());

        MetaCacheEntry<HiveExternalMetaCache.FileCacheKey, HiveExternalMetaCache.FileCacheValue> fileCache =
                hiveMetaStoreCache.entry(0, HiveExternalMetaCache.ENTRY_FILE,
                        HiveExternalMetaCache.FileCacheKey.class,
                        HiveExternalMetaCache.FileCacheValue.class);
        MetaCacheEntry<HiveExternalMetaCache.PartitionCacheKey, HivePartition> partitionCache =
                hiveMetaStoreCache.entry(0, HiveExternalMetaCache.ENTRY_PARTITION,
                        HiveExternalMetaCache.PartitionCacheKey.class,
                        HivePartition.class);
        MetaCacheEntry<HiveExternalMetaCache.PartitionValueCacheKey, HiveExternalMetaCache.HivePartitionValues>
                partitionValuesCache = hiveMetaStoreCache.entry(0, HiveExternalMetaCache.ENTRY_PARTITION_VALUES,
                HiveExternalMetaCache.PartitionValueCacheKey.class,
                HiveExternalMetaCache.HivePartitionValues.class);

        String dbName = "db";
        String tbName = "tb";
        String tbName2 = "tb2";

        putCache(fileCache, partitionCache, partitionValuesCache, dbName, tbName);
        Assertions.assertEquals(2, entrySize(fileCache));
        Assertions.assertEquals(1, entrySize(partitionCache));
        Assertions.assertEquals(1, entrySize(partitionValuesCache));

        putCache(fileCache, partitionCache, partitionValuesCache, dbName, tbName2);
        Assertions.assertEquals(4, entrySize(fileCache));
        Assertions.assertEquals(2, entrySize(partitionCache));
        Assertions.assertEquals(2, entrySize(partitionValuesCache));

        hiveMetaStoreCache.invalidateTableCache(NameMapping.createForTest(dbName, tbName2));
        Assertions.assertEquals(2, entrySize(fileCache));
        Assertions.assertEquals(1, entrySize(partitionCache));
        Assertions.assertEquals(1, entrySize(partitionValuesCache));

        hiveMetaStoreCache.invalidateTableCache(NameMapping.createForTest(dbName, tbName));
        Assertions.assertEquals(0, entrySize(fileCache));
        Assertions.assertEquals(0, entrySize(partitionCache));
        Assertions.assertEquals(0, entrySize(partitionValuesCache));
    }

    @Test
    public void testInvalidatePartitionCacheClearsStaleFileCacheOnPartitionMiss() {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "refresh", 1, false);
        ThreadPoolExecutor listExecutor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "file", 1, false);
        try {
            HiveExternalMetaCache cache = new HiveExternalMetaCache(executor, listExecutor);
            cache.initCatalog(0, new HashMap<>());

            MetaCacheEntry<HiveExternalMetaCache.FileCacheKey, HiveExternalMetaCache.FileCacheValue> fileCache =
                    cache.entry(0, HiveExternalMetaCache.ENTRY_FILE,
                            HiveExternalMetaCache.FileCacheKey.class,
                            HiveExternalMetaCache.FileCacheValue.class);

            String dbName = "db";
            String tbName = "tb";
            NameMapping nameMapping = NameMapping.createForTest(dbName, tbName);
            long catalogId = nameMapping.getCtlId();
            long tableId = Util.genIdByName(dbName, tbName);
            long otherTableId = Util.genIdByName(dbName, "tb2");

            String targetPartName = "dt=2024-01-01";
            List<String> targetValues = Collections.singletonList("2024-01-01");
            String otherPartName = "dt=2024-01-02";
            List<String> otherValues = Collections.singletonList("2024-01-02");

            // Neither the `partition` cache nor the `partition_values` cache is populated for this table,
            // simulating entries that were evicted or never loaded. invalidatePartitionCache must still
            // clear the stale file listing: it derives the partition values from the partition name and
            // cannot rebuild the exact FileCacheKey (which needs the partition path / input format).
            HiveExternalMetaCache.FileCacheKey targetFileKey = new HiveExternalMetaCache.FileCacheKey(
                    catalogId, tableId, "/wh/db/tb/" + targetPartName, "orc", targetValues);
            // Same table, a different partition -> must be kept.
            HiveExternalMetaCache.FileCacheKey otherPartFileKey = new HiveExternalMetaCache.FileCacheKey(
                    catalogId, tableId, "/wh/db/tb/" + otherPartName, "orc", otherValues);
            // A different table that merely shares the same partition value names at a different location
            // -> must be kept (the fallback is intentionally scoped by table id, not by values alone).
            HiveExternalMetaCache.FileCacheKey otherTableFileKey = new HiveExternalMetaCache.FileCacheKey(
                    catalogId, otherTableId, "/wh/db/tb2/" + targetPartName, "orc", targetValues);
            fileCache.put(targetFileKey, new HiveExternalMetaCache.FileCacheValue());
            fileCache.put(otherPartFileKey, new HiveExternalMetaCache.FileCacheValue());
            fileCache.put(otherTableFileKey, new HiveExternalMetaCache.FileCacheValue());
            Assertions.assertEquals(3, entrySize(fileCache));

            // Partition-level refresh for the target partition. Even though its `partition` cache entry
            // is missing, the stale file listing for that partition must still be invalidated.
            cache.invalidatePartitionCache(nameMapping, targetPartName);

            Assertions.assertNull(fileCache.getIfPresent(targetFileKey),
                    "stale file cache for the refreshed partition must be cleared even on partition cache miss");
            Assertions.assertNotNull(fileCache.getIfPresent(otherPartFileKey),
                    "file cache for other partitions of the same table must NOT be affected");
            Assertions.assertNotNull(fileCache.getIfPresent(otherTableFileKey),
                    "file cache for other tables sharing the same partition values must NOT be affected");
            Assertions.assertEquals(2, entrySize(fileCache));
        } finally {
            executor.shutdownNow();
            listExecutor.shutdownNow();
        }
    }

    @Test
    public void testPartitionValuesEstimateIsPreparedAgainAfterCopy() {
        HiveExternalMetaCache.PartitionValueCacheKey key = new HiveExternalMetaCache.PartitionValueCacheKey(
                NameMapping.createForTest("db", "tbl"), Collections.emptyList());
        PartitionKey partitionKey = new PartitionKey();
        ListPartitionItem partitionItem = new ListPartitionItem(Collections.singletonList(partitionKey));
        partitionItem.setDefaultPartition(true);
        HashMap<Long, PartitionItem> items = new HashMap<>();
        items.put(1L, partitionItem);
        HashBiMap<String, Long> names = HashBiMap.create();
        names.put("p", 1L);
        HashMap<Long, List<String>> partitionValues = new HashMap<>();
        partitionValues.put(1L, Collections.emptyList());
        HiveExternalMetaCache.HivePartitionValues values = new HiveExternalMetaCache.HivePartitionValues(
                items, names, partitionValues);

        values.sealForPublication();
        values.prepareSizeEstimate(key);
        Assertions.assertTrue(values.getSizeEstimate().isComplete());
        Assertions.assertTrue(values.getSizeEstimate().getBytes() > 0L);

        HiveExternalMetaCache.HivePartitionValues copy = values.mutableCopy();
        Assertions.assertFalse(copy.getSizeEstimate().isComplete());
        copy.sealForPublication();
        copy.prepareSizeEstimate(new HiveExternalMetaCache.PartitionValueCacheKey(
                key.getNameMapping(), null));
        Assertions.assertTrue(copy.getSizeEstimate().isComplete());
        Assertions.assertTrue(copy.getSizeEstimate().getBytes() > 0L);
        ListPartitionItem publishedItem = (ListPartitionItem) values.getIdToPartitionItem().get(1L);
        Assertions.assertSame(partitionItem, publishedItem,
                "cache publication must not rewrite common catalog partition objects");
        Assertions.assertSame(partitionKey, publishedItem.getItems().get(0));
    }

    @Test
    public void testPartitionValuesEstimateSupportsRealLiteralGraph() throws Exception {
        List<Type> types = java.util.Arrays.asList(Type.STRING, Type.INT, Type.DATEV2, Type.DECIMALV2);
        HiveExternalMetaCache.PartitionValueCacheKey key = new HiveExternalMetaCache.PartitionValueCacheKey(
                NameMapping.createForTest("db", "tbl"), types);
        PartitionKey partitionKey = PartitionKey.createListPartitionKeyWithTypes(
                java.util.Arrays.asList(
                        new PartitionValue("tail-value"),
                        new PartitionValue("42"),
                        new PartitionValue("2026-08-12"),
                        new PartitionValue("123456789.0123")),
                types, true);
        ListPartitionItem partitionItem = new ListPartitionItem(Collections.singletonList(partitionKey));
        HashMap<Long, PartitionItem> items = new HashMap<>();
        items.put(1L, partitionItem);
        HashBiMap<String, Long> names = HashBiMap.create();
        names.put("s=tail-value/i=42/d=2026-08-12/n=123456789.0123", 1L);
        HashMap<Long, List<String>> partitionValues = new HashMap<>();
        partitionValues.put(1L, java.util.Arrays.asList(
                "tail-value", "42", "2026-08-12", "123456789.0123"));
        HiveExternalMetaCache.HivePartitionValues values = new HiveExternalMetaCache.HivePartitionValues(
                items, names, partitionValues);

        values.sealForPublication();
        values.prepareSizeEstimate(key);

        Assertions.assertTrue(values.getSizeEstimate().isComplete(),
                values.getSizeEstimate().getIncompleteReason());
        long estimatedBytes = values.getSizeEstimate().getBytes();
        PartitionKey publishedKey = ((ListPartitionItem) values.getIdToPartitionItem().get(1L)).getItems().get(0);
        StringLiteral publishedString = (StringLiteral) publishedKey.getKeys().get(0);
        // Exercise normal read-only lazy paths after publication. Their bounded memoized state is
        // covered by estimator headroom without changing or cloning common expression classes.
        publishedString.getExprName();
        values.getSortedPartitionRanges().orElseThrow(AssertionError::new).sortedPartitions
                .forEach(partition -> partition.range.toString());
        values.prepareSizeEstimate(key);
        Assertions.assertEquals(estimatedBytes, values.getSizeEstimate().getBytes());
        Assertions.assertSame(partitionKey, publishedKey,
                "cache publication must not rewrite common catalog partition objects");
    }

    @Test
    public void testPartitionValuesFormulaAgainstJolOwnedGraph() throws Exception {
        List<Type> types = Collections.singletonList(Type.STRING);
        HiveExternalMetaCache.PartitionValueCacheKey key = new HiveExternalMetaCache.PartitionValueCacheKey(
                NameMapping.createForTest("db", "tbl"), types);
        HiveExternalMetaCache.HivePartitionValues empty = realPartitionValues(types, 0, 16);
        HiveExternalMetaCache.HivePartitionValues populated = realPartitionValues(types, 32, 16);
        HiveExternalMetaCache.HivePartitionValues shortTail = realPartitionValues(types, 1, 16);
        HiveExternalMetaCache.HivePartitionValues longTail = realPartitionValues(types, 1, 4096);

        long emptyEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(key, empty).getBytes();
        long populatedEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(key, populated).getBytes();
        long shortTailEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(key, shortTail).getBytes();
        long longTailEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(key, longTail).getBytes();

        EstimatorCalibrationAssertions.assertConservativeDelta(
                "hive partition values", emptyEstimate, populatedEstimate, empty, populated);
        EstimatorCalibrationAssertions.assertConservativeDelta(
                "hive long-tail partition", shortTailEstimate, longTailEstimate, shortTail, longTail);
    }

    @Test
    public void testFileGenerationsStayMonotonicAcrossPolicyRebuild() {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "refresh", 1, false);
        ThreadPoolExecutor listExecutor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "file", 1, false);
        try {
            HiveExternalMetaCache cache = new HiveExternalMetaCache(executor, listExecutor);
            cache.initCatalog(0, new HashMap<>());
            cache.invalidateTable(0L, "db", "table");
            long beforeRebuild = cache.getFileCacheInvalidationGeneration(0L);
            Assertions.assertTrue(beforeRebuild >= 1L);

            // A cache-policy ALTER rebuilds the cache group under the same catalog id; statement
            // keys embed the generation, so it must never restart from zero.
            cache.invalidateCatalog(0L);
            cache.initCatalog(0, new HashMap<>());
            Assertions.assertTrue(cache.getFileCacheInvalidationGeneration(0L) > beforeRebuild);
        } finally {
            executor.shutdownNow();
            listExecutor.shutdownNow();
        }
    }

    @Test
    public void testPermanentDropPrunesGenerationCounters() throws Exception {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "refresh", 1, false);
        ThreadPoolExecutor listExecutor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, 1, "file", 1, false);
        try {
            HiveExternalMetaCache cache = new HiveExternalMetaCache(executor, listExecutor);
            cache.initCatalog(0, new HashMap<>());
            cache.invalidateTable(0L, "db", "table");
            Assertions.assertTrue(cache.getFileCacheInvalidationGeneration(0L) >= 1L);
            Assertions.assertEquals(1, generationMapSize(cache, "fileCacheInvalidationGenerations"));

            // DROP CATALOG: the id is never reused, so create/use/drop churn must not
            // accumulate counter records for the FE lifetime.
            cache.invalidateCatalog(0L);
            cache.onCatalogPermanentlyRemoved(0L);
            Assertions.assertEquals(0, generationMapSize(cache, "fileCacheInvalidationGenerations"));
            Assertions.assertEquals(0, generationMapSize(cache, "fileCacheValueGenerations"));

            // An in-flight scan reading the generation after the drop must not recreate it.
            Assertions.assertEquals(0L, cache.getFileCacheInvalidationGeneration(0L));
            Assertions.assertEquals(0, generationMapSize(cache, "fileCacheInvalidationGenerations"));
        } finally {
            executor.shutdownNow();
            listExecutor.shutdownNow();
        }
    }

    private static int generationMapSize(HiveExternalMetaCache cache, String fieldName) throws Exception {
        java.lang.reflect.Field field = HiveExternalMetaCache.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return ((java.util.Map<?, ?>) field.get(cache)).size();
    }

    @Test
    public void testReplacementSizingWithAliasKeyPreservesRetainedKeyWidth() {
        // Drop/add partition events replace through an alias key whose type list is null but
        // that compares equal to the retained wide key; the estimate must keep charging the
        // retained key's type-list width from the value's column count.
        List<Type> wideTypes = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            wideTypes.add(Type.STRING);
        }
        NameMapping mapping = NameMapping.createForTest("db", "tbl");
        HiveExternalMetaCache.PartitionValueCacheKey wideKey =
                new HiveExternalMetaCache.PartitionValueCacheKey(mapping, wideTypes);
        HiveExternalMetaCache.PartitionValueCacheKey aliasKey =
                new HiveExternalMetaCache.PartitionValueCacheKey(mapping, null);
        Assertions.assertEquals(wideKey, aliasKey);
        HiveExternalMetaCache.HivePartitionValues values = new HiveExternalMetaCache.HivePartitionValues(
                new HashMap<>(), HashBiMap.create(), new HashMap<>(), 0L, wideTypes.size());

        long loadedEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(
                wideKey, values).getBytes();
        long replacedEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(
                aliasKey, values.mutableCopy()).getBytes();
        Assertions.assertEquals(loadedEstimate, replacedEstimate);
    }

    @Test
    public void testPartitionColumnWidthFormulaAgainstJolOwnedGraph() throws Exception {
        // The per-partition column-width term must track a real narrow-vs-wide literal graph.
        List<Type> narrowTypes = Collections.singletonList(Type.STRING);
        List<Type> wideTypes = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            wideTypes.add(Type.STRING);
        }
        HiveExternalMetaCache.PartitionValueCacheKey narrowKey =
                new HiveExternalMetaCache.PartitionValueCacheKey(
                        NameMapping.createForTest("db", "tbl"), narrowTypes);
        HiveExternalMetaCache.PartitionValueCacheKey wideKey =
                new HiveExternalMetaCache.PartitionValueCacheKey(
                        NameMapping.createForTest("db", "tbl"), wideTypes);
        HiveExternalMetaCache.HivePartitionValues narrow = realPartitionValues(narrowTypes, 32, 16);
        HiveExternalMetaCache.HivePartitionValues wide = realWidePartitionValues(wideTypes, 32, 16);
        long narrowEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(
                narrowKey, narrow).getBytes();
        long wideEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(
                wideKey, wide).getBytes();
        EstimatorCalibrationAssertions.assertConservativeDelta(
                "hive wide partition columns", narrowEstimate, wideEstimate, narrow, wide);
    }

    private HiveExternalMetaCache.HivePartitionValues realWidePartitionValues(
            List<Type> types, int partitionCount, int valueLength) throws Exception {
        Map<Long, PartitionItem> items = new HashMap<>();
        HashBiMap<String, Long> names = HashBiMap.create();
        Map<Long, List<String>> values = new HashMap<>();
        for (int index = 0; index < partitionCount; index++) {
            long id = index + 1L;
            // Mirror production: the per-column decoded values are segments of the partition
            // name (their total length tracks the name), and the PartitionKey literals share
            // the same String references as the decoded value list.
            int segmentLength = Math.max(1, valueLength / types.size());
            List<PartitionValue> partitionValues = new ArrayList<>();
            List<String> rawValues = new ArrayList<>();
            StringBuilder name = new StringBuilder("p").append(index);
            for (int column = 0; column < types.size(); column++) {
                String segment = "c" + column + "_" + index
                        + String.join("", Collections.nCopies(segmentLength, "x"));
                name.append('/').append(segment);
                rawValues.add(segment);
                partitionValues.add(new PartitionValue(segment));
            }
            PartitionKey partitionKey = PartitionKey.createListPartitionKeyWithTypes(
                    partitionValues, types, true);
            items.put(id, new ListPartitionItem(Collections.singletonList(partitionKey)));
            names.put(name.toString(), id);
            values.put(id, rawValues);
        }
        HiveExternalMetaCache.HivePartitionValues result =
                new HiveExternalMetaCache.HivePartitionValues(items, names, values);
        result.sealForPublication();
        return result;
    }

    @Test
    public void testEmptyTableKeyWidthFormulaAgainstJolOwnedGraph() throws Exception {
        // An empty partitioned table still retains the key's immutable type list; the estimate
        // must scale with the partition column width even when partitionCount is zero. Type
        // instances are shared catalog singletons, present on both sides of the delta.
        NameMapping mapping = NameMapping.createForTest("db", "tbl");
        List<Type> narrowTypes = Collections.singletonList(Type.STRING);
        List<Type> wideTypes = new java.util.ArrayList<>();
        for (int i = 0; i < 16; i++) {
            wideTypes.add(Type.STRING);
        }
        HiveExternalMetaCache.PartitionValueCacheKey narrowKey =
                new HiveExternalMetaCache.PartitionValueCacheKey(mapping, narrowTypes);
        HiveExternalMetaCache.PartitionValueCacheKey wideKey =
                new HiveExternalMetaCache.PartitionValueCacheKey(mapping, wideTypes);
        HiveExternalMetaCache.HivePartitionValues narrowValues = new HiveExternalMetaCache.HivePartitionValues(
                new HashMap<>(), HashBiMap.create(), new HashMap<>(), 0L, narrowTypes.size());
        HiveExternalMetaCache.HivePartitionValues wideValues = new HiveExternalMetaCache.HivePartitionValues(
                new HashMap<>(), HashBiMap.create(), new HashMap<>(), 0L, wideTypes.size());

        long narrowEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(
                narrowKey, narrowValues).getBytes();
        long wideEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(
                wideKey, wideValues).getBytes();
        EstimatorCalibrationAssertions.assertConservativeDelta(
                "hive empty table key width", narrowEstimate, wideEstimate,
                java.util.Arrays.asList(narrowKey, narrowValues),
                java.util.Arrays.asList(wideKey, wideValues));
    }

    private void putCache(
            MetaCacheEntry<HiveExternalMetaCache.FileCacheKey, HiveExternalMetaCache.FileCacheValue> fileCache,
            MetaCacheEntry<HiveExternalMetaCache.PartitionCacheKey, HivePartition> partitionCache,
            MetaCacheEntry<HiveExternalMetaCache.PartitionValueCacheKey, HiveExternalMetaCache.HivePartitionValues>
                    partitionValuesCache,
            String dbName, String tbName) {
        NameMapping nameMapping = NameMapping.createForTest(dbName, tbName);
        long catalogId = nameMapping.getCtlId();
        long fileId = Util.genIdByName(dbName, tbName);
        HiveExternalMetaCache.FileCacheKey fileCacheKey1 = new HiveExternalMetaCache.FileCacheKey(
                catalogId, fileId, tbName, "", new ArrayList<>());
        HiveExternalMetaCache.FileCacheKey fileCacheKey2 = HiveExternalMetaCache.FileCacheKey
                .createDummyCacheKey(catalogId, fileId, tbName, "");
        fileCache.put(fileCacheKey1, new HiveExternalMetaCache.FileCacheValue());
        fileCache.put(fileCacheKey2, new HiveExternalMetaCache.FileCacheValue());

        HiveExternalMetaCache.PartitionCacheKey partitionCacheKey = new HiveExternalMetaCache.PartitionCacheKey(
                nameMapping,
                new ArrayList<>()
        );
        partitionCache.put(partitionCacheKey,
                new HivePartition(nameMapping, false, "", "", new ArrayList<>(), new HashMap<>()));

        HiveExternalMetaCache.PartitionValueCacheKey partitionValueCacheKey
                = new HiveExternalMetaCache.PartitionValueCacheKey(nameMapping, new ArrayList<>());
        partitionValuesCache.put(partitionValueCacheKey, new HiveExternalMetaCache.HivePartitionValues());

    }

    private long entrySize(MetaCacheEntry<?, ?> entry) {
        AtomicLong count = new AtomicLong();
        entry.forEach((k, v) -> count.incrementAndGet());
        return count.get();
    }

    private long partitionValueWeight(
            HiveExternalMetaCache.PartitionValueCacheKey key, int partitionCount) {
        Map<Long, PartitionItem> items = sizeOnlyMap(partitionCount);
        HiveExternalMetaCache.HivePartitionValues values =
                new HiveExternalMetaCache.HivePartitionValues(
                        items, null, null, partitionCount * 16L, 1);
        MetaCacheSizeEstimate estimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(key, values);
        Assertions.assertTrue(estimate.isComplete(), estimate.getIncompleteReason());
        return estimate.getBytes();
    }

    private HiveExternalMetaCache.HivePartitionValues realPartitionValues(
            List<Type> types, int partitionCount, int valueLength) throws Exception {
        Map<Long, PartitionItem> items = new HashMap<>();
        HashBiMap<String, Long> names = HashBiMap.create();
        Map<Long, List<String>> values = new HashMap<>();
        for (int index = 0; index < partitionCount; index++) {
            String value = "p" + index + String.join("", Collections.nCopies(valueLength, "x"));
            long id = index + 1L;
            PartitionKey partitionKey = PartitionKey.createListPartitionKeyWithTypes(
                    Collections.singletonList(new PartitionValue(value)), types, true);
            items.put(id, new ListPartitionItem(Collections.singletonList(partitionKey)));
            names.put("p=" + value, id);
            values.put(id, Collections.singletonList(value));
        }
        HiveExternalMetaCache.HivePartitionValues result =
                new HiveExternalMetaCache.HivePartitionValues(items, names, values);
        result.sealForPublication();
        return result;
    }

    @SuppressWarnings("unchecked")
    private <K, V> Map<K, V> sizeOnlyMap(int size) {
        Map<K, V> map = Mockito.mock(Map.class);
        Mockito.when(map.size()).thenReturn(size);
        return map;
    }

    @Test
    public void testFileCacheKeyIdentity_SameInputFormat_Equal() {
        long catalogId = 1L;
        long id = 100L;
        String location = "hdfs://namenode/warehouse/db/tbl/dt=2024-01-01";
        String inputFormat = "org.apache.hadoop.mapred.TextInputFormat";
        ArrayList<String> partitionValues = new ArrayList<>();

        HiveExternalMetaCache.FileCacheKey key1 = new HiveExternalMetaCache.FileCacheKey(
                catalogId, id, location, inputFormat, partitionValues);
        HiveExternalMetaCache.FileCacheKey key2 = new HiveExternalMetaCache.FileCacheKey(
                catalogId, id, location, inputFormat, partitionValues);

        Assertions.assertEquals(key1, key2,
                "Keys with same catalogId, location, inputFormat and partitionValues must be equal");
        Assertions.assertEquals(key1.hashCode(), key2.hashCode(),
                "Equal keys must have equal hashCodes");
    }

    @Test
    public void testFileCacheKeyIdentity_DifferentInputFormat_NotEqual() {
        long catalogId = 1L;
        long id = 100L;
        String location = "hdfs://namenode/warehouse/db/tbl/dt=2024-01-01";
        ArrayList<String> partitionValues = new ArrayList<>();

        // TextInputFormat table and LzoTextInputFormat table share the same partition path.
        // Without inputFormat in the cache identity they would collide and one table could
        // inherit the other's file list (e.g. TextInputFormat table inherits filtered .lzo
        // listing, or LZO table inherits an unfiltered, splittable listing).
        HiveExternalMetaCache.FileCacheKey textKey = new HiveExternalMetaCache.FileCacheKey(
                catalogId, id, location,
                "org.apache.hadoop.mapred.TextInputFormat", partitionValues);
        HiveExternalMetaCache.FileCacheKey lzoKey = new HiveExternalMetaCache.FileCacheKey(
                catalogId, id, location,
                "com.hadoop.mapreduce.LzoTextInputFormat", partitionValues);

        Assertions.assertNotEquals(textKey, lzoKey,
                "Keys with different inputFormats must NOT be equal even when location is identical");
        Assertions.assertNotEquals(textKey.hashCode(), lzoKey.hashCode(),
                "Keys with different inputFormats should have different hashCodes");
    }

    @Test
    public void testFileCacheKeyIdentity_AllLzoVariants_Distinct() {
        long catalogId = 1L;
        long id = 100L;
        String location = "hdfs://namenode/warehouse/db/tbl/dt=2024-01-01";
        ArrayList<String> partitionValues = new ArrayList<>();

        HiveExternalMetaCache.FileCacheKey lzoKey = new HiveExternalMetaCache.FileCacheKey(
                catalogId, id, location, "com.hadoop.compression.lzo.LzoTextInputFormat", partitionValues);
        HiveExternalMetaCache.FileCacheKey lzoMrKey = new HiveExternalMetaCache.FileCacheKey(
                catalogId, id, location, "com.hadoop.mapreduce.LzoTextInputFormat", partitionValues);
        HiveExternalMetaCache.FileCacheKey deprecatedLzoKey = new HiveExternalMetaCache.FileCacheKey(
                catalogId, id, location, "com.hadoop.mapred.DeprecatedLzoTextInputFormat", partitionValues);

        // All three LZO variants are distinct input formats and must produce distinct cache keys.
        Assertions.assertNotEquals(lzoKey, lzoMrKey);
        Assertions.assertNotEquals(lzoKey, deprecatedLzoKey);
        Assertions.assertNotEquals(lzoMrKey, deprecatedLzoKey);
    }

    @Test
    public void testFileCacheKeyIdentity_DummyKey_IgnoresInputFormat() {
        // Dummy keys are keyed by (catalogId, id) only; inputFormat must not affect them.
        long catalogId = 1L;
        long id = 100L;
        String location = "hdfs://namenode/warehouse/db/tbl";

        HiveExternalMetaCache.FileCacheKey dummy1 = HiveExternalMetaCache.FileCacheKey
                .createDummyCacheKey(catalogId, id, location, "org.apache.hadoop.mapred.TextInputFormat");
        HiveExternalMetaCache.FileCacheKey dummy2 = HiveExternalMetaCache.FileCacheKey
                .createDummyCacheKey(catalogId, id, location, "com.hadoop.mapreduce.LzoTextInputFormat");

        Assertions.assertEquals(dummy1, dummy2,
                "Dummy keys with same catalogId and id must be equal regardless of inputFormat");
        Assertions.assertEquals(dummy1.hashCode(), dummy2.hashCode());
    }
}
