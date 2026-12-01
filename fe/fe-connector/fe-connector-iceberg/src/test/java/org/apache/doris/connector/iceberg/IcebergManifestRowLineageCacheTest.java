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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.cache.CatalogMetaCache;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

class IcebergManifestRowLineageCacheTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()));

    @ParameterizedTest
    @CsvSource({"0,false", "0,true", "5,false", "5,true"})
    void upgradedManifestDoesNotReusePreUpgradeFiles(int addedRows, boolean asynchronous) throws Exception {
        try (InMemoryCatalog catalog = catalog(); CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            Table table = v2Table(catalog);
            ManifestFile before = table.currentSnapshot().dataManifests(table.io()).get(0);
            IcebergManifestCache cache = new IcebergManifestCache(owner, Collections.emptyMap());
            ManifestCacheValue old = cache.getManifestCacheValue(before, table);
            Assertions.assertNull(old.getDataFiles().get(0).firstRowId());

            table.updateProperties().set("format-version", "3").commit();
            Assertions.assertSame(old, cache.getManifestCacheValue(before, table),
                    "a property-only upgrade has not assigned row IDs to the old snapshot");
            append(table, "/data/new.parquet", addedRows);
            ManifestFile upgraded = manifestAt(table, before.path());
            Assertions.assertEquals((long) addedRows, upgraded.firstRowId());
            Assertions.assertEquals(before.path(), upgraded.path());

            ManifestCacheValue current = asynchronous
                    ? cache.getManifestCacheValueFuture(upgraded, table, "upgraded").toCompletableFuture().join()
                    : cache.getManifestCacheValue(upgraded, table);
            assertMatchesSdk(table, current, table.currentSnapshot().snapshotId());
            Assertions.assertNotSame(old, current);
            Assertions.assertSame(current, cache.getCachedManifestValue(upgraded, table, null));
            Assertions.assertSame(old, cache.getManifestCacheValue(before, table),
                    "the upgrade must not contaminate the historical manifest context");
            Assertions.assertEquals(2, cache.size());
        }
    }

    @Test
    void statementReaderAndWarmProbeSeparateHistoricalAndCurrentManifests() throws Exception {
        try (InMemoryCatalog catalog = catalog(); CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            Table table = v2Table(catalog);
            long oldSnapshot = table.currentSnapshot().snapshotId();
            ManifestFile before = table.currentSnapshot().dataManifests(table.io()).get(0);
            table.updateProperties().set("format-version", "3").commit();
            append(table, "/data/new.parquet", 5);
            ManifestFile upgraded = manifestAt(table, before.path());
            IcebergManifestCache cache = new IcebergManifestCache(owner, Collections.emptyMap());

            try (IcebergManifestReader reader = new IcebergManifestReader(cache, table, "lineage", () -> { })) {
                ManifestCacheValue current = reader.readFuture(upgraded).toCompletableFuture().join();
                Assertions.assertNull(reader.cachedOnly(before),
                        "warming V3 must not make the V2 context a cache hit");
                ManifestCacheValue historical = reader.readFuture(before).toCompletableFuture().join();
                assertMatchesSdk(table, historical, oldSnapshot);
                assertMatchesSdk(table, current, table.currentSnapshot().snapshotId());
                Assertions.assertSame(historical, reader.read(before));
                Assertions.assertSame(current, reader.read(upgraded));
                Assertions.assertEquals(0, reader.inFlightCount());
            }
        }
    }

    @Test
    void branchesSharingAManifestKeepTheirOwnInheritedRowIds() throws Exception {
        try (InMemoryCatalog catalog = catalog(); CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            Table table = v2Table(catalog);
            long oldSnapshot = table.currentSnapshot().snapshotId();
            String sharedPath = table.currentSnapshot().dataManifests(table.io()).get(0).path();
            table.updateProperties().set("format-version", "3").commit();
            append(table, "/data/main.parquet", 5);
            long mainSnapshot = table.currentSnapshot().snapshotId();
            ManifestFile main = manifestAt(table, sharedPath);
            table.manageSnapshots().createBranch("other", oldSnapshot).commit();
            table.newFastAppend().toBranch("other").appendFile(file("/data/other.parquet", 1)).commit();
            long otherSnapshot = table.refs().get("other").snapshotId();
            ManifestFile other = table.snapshot(otherSnapshot).dataManifests(table.io()).stream()
                    .filter(manifest -> manifest.path().equals(sharedPath)).findFirst().orElseThrow();
            Assertions.assertNotEquals(main.firstRowId(), other.firstRowId());
            IcebergManifestCache cache = new IcebergManifestCache(owner, Collections.emptyMap());
            ManifestCacheValue mainFiles = cache.getManifestCacheValue(main, table);
            ManifestCacheValue otherFiles = cache.getManifestCacheValueFuture(other, table, "other")
                    .toCompletableFuture().join();
            assertMatchesSdk(table, mainFiles, mainSnapshot);
            assertMatchesSdk(table, otherFiles, otherSnapshot);
            Assertions.assertNotSame(mainFiles, otherFiles);
            Assertions.assertSame(mainFiles, cache.getManifestCacheValue(main.copy(), table),
                    "equivalent descriptors must still share parsed files");
        }
    }

    @Test
    void keyFactoryDistinguishesNullAndZeroAndAccountsForTheBoxedId() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = v2Table(catalog);
            ManifestFile before = table.currentSnapshot().dataManifests(table.io()).get(0);
            table.updateProperties().set("format-version", "3").commit();
            append(table, "/data/empty.parquet", 0);
            ManifestFile upgraded = manifestAt(table, before.path());
            Assertions.assertEquals(0L, upgraded.firstRowId());
            IcebergManifestEntryKey legacy = IcebergManifestEntryKey.of(before);
            IcebergManifestEntryKey zero = IcebergManifestEntryKey.of(upgraded);
            Assertions.assertNotEquals(legacy, zero);
            HashSet<IcebergManifestEntryKey> contexts = new HashSet<>();
            contexts.add(legacy);
            contexts.add(zero);
            contexts.add(IcebergManifestEntryKey.of(upgraded.copy()));
            Assertions.assertEquals(2, contexts.size());
            Assertions.assertTrue(IcebergCacheSizeEstimator.estimateManifestKey(zero)
                    > IcebergCacheSizeEstimator.estimateManifestKey(legacy));
        }
    }

    private static void assertMatchesSdk(Table table, ManifestCacheValue value, long snapshotId) throws Exception {
        Map<String, DataFile> expected = new HashMap<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(snapshotId).planFiles()) {
            for (FileScanTask task : tasks) {
                expected.put(task.file().location(), task.file());
            }
        }
        Assertions.assertFalse(value.getDataFiles().isEmpty());
        for (DataFile file : value.getDataFiles()) {
            DataFile sdk = expected.get(file.location());
            Assertions.assertNotNull(sdk);
            Assertions.assertEquals(sdk.firstRowId(), file.firstRowId(), file.location());
            Assertions.assertEquals(sdk.fileSequenceNumber(), file.fileSequenceNumber(), file.location());
        }
    }

    private static InMemoryCatalog catalog() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Table v2Table(InMemoryCatalog catalog) {
        Table table = catalog.createTable(TableIdentifier.of("db", "lineage"), SCHEMA,
                PartitionSpec.unpartitioned(), Collections.singletonMap("format-version", "2"));
        append(table, "/data/old.parquet", 10);
        return table;
    }

    private static void append(Table table, String path, int rows) {
        table.newFastAppend().appendFile(file(path, rows)).commit();
    }

    private static DataFile file(String path, int rows) {
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath(path)
                .withFileSizeInBytes(100).withRecordCount(rows).build();
    }

    private static ManifestFile manifestAt(Table table, String path) {
        return table.currentSnapshot().dataManifests(table.io()).stream()
                .filter(manifest -> manifest.path().equals(path)).findFirst().orElseThrow();
    }
}
