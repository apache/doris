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

package org.apache.doris.datasource.iceberg;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.metacache.ExternalMetaCache;
import org.apache.doris.datasource.metacache.ExternalMetaCacheRegistry;
import org.apache.doris.datasource.metacache.MetaCacheEntry;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Types;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class IcebergManifestCacheInvalidationTest {
    private static final Map<String, AtomicInteger> MANIFEST_OPENS = new ConcurrentHashMap<>();

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testCatalogRefreshDropsWriteCacheWithoutReadEntriesAndAfterRepopulation() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Generation generation = fixture.generation(1L, new ExecutionAuthenticator() { });
            FileIO writeIO = fixture.writeIO(generation);
            read(generation.manifest, writeIO);
            fixture.assertNoReadEntry(generation);
            int firstRead = opens(generation.manifest);
            Assert.assertTrue(firstRead > 0);

            fixture.manager.invalidateCatalog(generation.id);
            Assert.assertFalse(fixture.cache.isCatalogInitialized(generation.id));
            read(generation.manifest, writeIO);
            Assert.assertTrue("Catalog refresh must discover write IO even without read entries",
                    opens(generation.manifest) > firstRead);
            int repopulated = opens(generation.manifest);

            // Retained writers can refill an SDK cache, so a later refresh must discover the same IO again.
            fixture.manager.invalidateCatalog(generation.id);
            Assert.assertFalse("Refresh must not recreate the retired catalog group",
                    fixture.cache.isCatalogInitialized(generation.id));
            read(generation.manifest, writeIO);
            Assert.assertTrue(opens(generation.manifest) > repopulated);
            fixture.cache.initCatalog(generation.id, Collections.emptyMap());
            Assert.assertSame(writeIO, fixture.writeIO(generation));
        }
    }

    @Test
    public void testHmsCatalogRefreshDiscoversWriteCacheWithoutReadEntries() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Generation generation = fixture.generation(1L, new ExecutionAuthenticator() { }, true);
            FileIO writeIO = fixture.writeIO(generation);
            read(generation.manifest, writeIO);
            fixture.assertNoReadEntry(generation);
            int firstRead = opens(generation.manifest);
            Assert.assertTrue(firstRead > 0);
            fixture.manager.invalidateCatalog(generation.id);
            Assert.assertFalse(fixture.cache.isCatalogInitialized(generation.id));
            read(generation.manifest, writeIO);
            Assert.assertTrue(opens(generation.manifest) > firstRead);
            int repopulated = opens(generation.manifest);
            fixture.manager.invalidateCatalog(generation.id);
            Assert.assertFalse(fixture.cache.isCatalogInitialized(generation.id));
            read(generation.manifest, writeIO);
            Assert.assertTrue(opens(generation.manifest) > repopulated);
        }
    }

    @Test
    public void testCatalogRefreshDoesNotDropAnotherCatalogWriteCache() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Generation first = fixture.generation(1L, new ExecutionAuthenticator() { });
            Generation other = fixture.generation(2L, new ExecutionAuthenticator() { });
            FileIO firstIO = fixture.writeIO(first);
            FileIO otherIO = fixture.writeIO(other);
            read(first.manifest, firstIO);
            read(other.manifest, otherIO);
            int firstReads = opens(first.manifest);
            int otherReads = opens(other.manifest);

            fixture.manager.invalidateCatalog(first.id);
            read(first.manifest, firstIO);
            read(other.manifest, otherIO);
            Assert.assertTrue(opens(first.manifest) > firstReads);
            Assert.assertEquals("A different catalog must retain its manifest cache", otherReads, opens(other.manifest));
        }
    }

    @Test
    public void testCatalogRefreshDropsRawReadCacheAfterTableEviction() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Generation generation = fixture.generation(1L, ExecutionAuthenticator.NO_OP);
            Table readTable = fixture.tables(generation.id).get(generation.mapping).getIcebergTable();
            read(generation.manifest, readTable.io());
            int firstReads = opens(generation.manifest);
            fixture.manager.invalidateTable(generation.id, "db", "events");
            fixture.assertNoReadEntry(generation);
            read(generation.manifest, generation.table.io());
            // Row checks can warm the SDK cache even after REFRESH TABLE; only catalog refresh drops its bytes.
            Assert.assertEquals(firstReads, opens(generation.manifest));

            fixture.manager.invalidateCatalog(generation.id);
            read(generation.manifest, generation.table.io());
            Assert.assertTrue("Evicting table entries must not hide a catalog-owned raw FileIO",
                    opens(generation.manifest) > firstReads);
        }
    }

    @Test
    public void testCatalogRefreshDropsRetainedAndReplacementGenerationCaches() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Generation retained = fixture.generation(1L, new ExecutionAuthenticator() { });
            FileIO retainedIO = fixture.writeIO(retained);
            read(retained.manifest, retainedIO);
            int retainedReads = opens(retained.manifest);
            Generation replacement = fixture.generation(1L, new ExecutionAuthenticator() { });
            FileIO replacementIO = fixture.writeIO(replacement);
            read(replacement.manifest, replacementIO);
            int replacementReads = opens(replacement.manifest);

            fixture.manager.invalidateCatalog(retained.id);
            read(retained.manifest, retainedIO);
            read(replacement.manifest, replacementIO);
            Assert.assertTrue(opens(retained.manifest) > retainedReads);
            Assert.assertTrue(opens(replacement.manifest) > replacementReads);
        }
    }

    @Test
    public void testScopedInvalidationsAfterCatalogRefreshDoNotRecreateGroup() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Generation generation = fixture.generation(1L, new ExecutionAuthenticator() { });
            FileIO writeIO = fixture.writeIO(generation);
            read(generation.manifest, writeIO);
            fixture.manager.invalidateCatalog(generation.id);
            Assert.assertFalse(fixture.cache.isCatalogInitialized(generation.id));
            read(generation.manifest, writeIO);
            int repopulated = opens(generation.manifest);

            fixture.manager.invalidateDb(generation.id, 2L, "db");
            fixture.manager.invalidateTable(generation.id, "db", "events");
            fixture.manager.invalidatePartitions(generation.id, "db", "events", Collections.singletonList("id=1"));
            Assert.assertFalse(fixture.cache.isCatalogInitialized(generation.id));
            read(generation.manifest, writeIO);
            Assert.assertEquals("Scoped invalidation must preserve its absent-group no-op behavior",
                    repopulated, opens(generation.manifest));
        }
    }

    private final class Fixture implements AutoCloseable {
        private final Map<Long, CatalogIf<?>> catalogs = new HashMap<>();
        private final List<Generation> generations = new ArrayList<>();
        private final List<IcebergExternalMetaCache.WritableTableLease> leases = new ArrayList<>();
        private final ExternalMetaCacheMgr manager;
        private final ExternalMetaCacheRegistry registry;
        private final IcebergExternalMetaCache cache;
        private final MockedStatic<Env> currentEnv;

        private Fixture() throws IllegalAccessException {
            Env env = Mockito.mock(Env.class);
            CatalogMgr catalogManager = Mockito.mock(CatalogMgr.class);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogManager);
            Mockito.doAnswer(invocation -> catalogs.get(invocation.getArgument(0)))
                    .when(catalogManager).getCatalog(Mockito.anyLong());
            currentEnv = Mockito.mockStatic(Env.class);
            currentEnv.when(Env::getCurrentEnv).thenReturn(env);
            manager = new ExternalMetaCacheMgr(true);
            registry = (ExternalMetaCacheRegistry) FieldUtils.readField(manager, "cacheRegistry", true);
            cache = (IcebergExternalMetaCache) registry.resolve(IcebergExternalMetaCache.ENGINE);
        }

        private Generation generation(long catalogId, ExecutionAuthenticator authenticator) throws Exception {
            return generation(catalogId, authenticator, false);
        }

        private Generation generation(long catalogId, ExecutionAuthenticator authenticator, boolean hms) throws Exception {
            Generation generation = new Generation(catalogId, authenticator, hms);
            generations.add(generation);
            catalogs.put(catalogId, generation.externalCatalog);
            cache.initCatalog(catalogId, Collections.emptyMap());
            return generation;
        }

        private MetaCacheEntry<NameMapping, IcebergTableCacheValue> tables(long catalogId) {
            return cache.entry(catalogId, IcebergExternalMetaCache.ENTRY_TABLE,
                    NameMapping.class, IcebergTableCacheValue.class);
        }

        private void assertNoReadEntry(Generation generation) {
            Assert.assertNull(tables(generation.id).peekIfPresent(generation.mapping));
        }

        private FileIO writeIO(Generation generation) throws Exception {
            ExternalTable target = Mockito.mock(ExternalTable.class);
            Mockito.when(target.getOrBuildNameMapping()).thenReturn(generation.mapping);
            IcebergExternalMetaCache.WritableTableLease lease = cache.acquireWritableIcebergTable(target, generation.ops);
            leases.add(lease);
            IcebergTransaction transaction = new IcebergTransaction(generation.ops);
            FieldUtils.writeField(transaction, "table", lease.getTable(), true);
            FieldUtils.writeField(transaction, "writableTableLease", lease, true);
            return transaction.newWriteTransaction().table().io();
        }

        @Override
        public void close() throws Exception {
            try {
                leases.forEach(IcebergExternalMetaCache.WritableTableLease::close);
                registry.allCaches().forEach(ExternalMetaCache::close);
            } finally {
                try {
                    for (Generation generation : generations) {
                        IcebergAuthenticatedFileIO.dropCache(generation.table.io());
                        ManifestFiles.dropCache(generation.table.io());
                        generation.catalog.close();
                        MANIFEST_OPENS.remove(new Path(generation.manifest.path()).toString());
                    }
                } finally {
                    try {
                        manager.getScanTaskExecutor(false).close();
                        manager.getScanTaskExecutor(true).close();
                        List<ExecutorService> executors = new ArrayList<>();
                        for (String field : new String[] {"rowCountRefreshExecutor", "commonRefreshExecutor",
                                "fileListingExecutor", "scheduleExecutor"}) {
                            executors.add((ExecutorService) FieldUtils.readField(manager, field, true));
                        }
                        executors.forEach(ExecutorService::shutdownNow);
                        for (ExecutorService executor : executors) {
                            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
                        }
                    } finally {
                        currentEnv.close();
                    }
                }
            }
        }
    }

    private final class Generation {
        private final long id;
        private final NameMapping mapping;
        private final HadoopCatalog catalog;
        private final Table table;
        private final ManifestFile manifest;
        private final IcebergMetadataOps ops = Mockito.mock(IcebergMetadataOps.class);
        private final ExternalCatalog externalCatalog;

        private Generation(long catalogId, ExecutionAuthenticator authenticator, boolean hms) throws Exception {
            id = catalogId;
            mapping = NameMapping.createForTest(id, "db", "events");
            Configuration conf = new Configuration();
            conf.setClass("fs.file.impl", CountingFileSystem.class, org.apache.hadoop.fs.FileSystem.class);
            conf.setBoolean("fs.file.impl.disable.cache", true);
            catalog = new HadoopCatalog();
            catalog.setConf(conf);
            Map<String, String> properties = new HashMap<>();
            properties.put(CatalogProperties.WAREHOUSE_LOCATION,
                    temporaryFolder.newFolder().toURI().toString());
            properties.put(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "true");
            catalog.initialize("catalog", properties);
            table = catalog.createTable(TableIdentifier.of("db", "events"),
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned());
            ManifestWriter<DataFile> writer = ManifestFiles.write(2, table.spec(),
                    table.io().newOutputFile(table.location() + "/cache.avro"), 1L);
            try (ManifestWriter<DataFile> ignored = writer) {
                writer.add(DataFiles.builder(table.spec()).withPath(table.location() + "/data.parquet")
                        .withFormat(FileFormat.PARQUET).withFileSizeInBytes(1).withRecordCount(1).build());
            }
            manifest = writer.toManifestFile();
            Mockito.when(ops.getExecutionAuthenticator()).thenReturn(authenticator);
            IcebergCatalogResourceTracker.ResourceLease resourceLease =
                    Mockito.mock(IcebergCatalogResourceTracker.ResourceLease.class);
            if (hms) {
                HMSExternalCatalog hmsCatalog = Mockito.mock(HMSExternalCatalog.class);
                externalCatalog = hmsCatalog;
                Mockito.when(hmsCatalog.getIcebergMetadataOps()).thenReturn(ops);
                HMSExternalCatalog.IcebergTableLoadContext context =
                        Mockito.mock(HMSExternalCatalog.IcebergTableLoadContext.class);
                Mockito.when(hmsCatalog.beginIcebergTableLoad()).thenReturn(context);
                Mockito.when(context.getOps()).thenReturn(ops);
                Mockito.when(context.getAuthenticator()).thenReturn(authenticator);
                Mockito.when(context.getStorageProperties()).thenReturn(Collections.emptyMap());
                Mockito.when(context.loadTable("db", "events")).thenReturn(table);
                Mockito.when(context.promote()).thenReturn(resourceLease);
            } else {
                IcebergExternalCatalog icebergCatalog = Mockito.mock(IcebergExternalCatalog.class);
                externalCatalog = icebergCatalog;
                Mockito.when(icebergCatalog.getMetadataOps()).thenReturn(ops);
                IcebergExternalCatalog.TableLoadContext context =
                        Mockito.mock(IcebergExternalCatalog.TableLoadContext.class);
                Mockito.when(icebergCatalog.beginTableLoad()).thenReturn(context);
                Mockito.when(context.getOps()).thenReturn(ops);
                Mockito.when(context.getAuthenticator()).thenReturn(authenticator);
                Mockito.when(context.getStorageProperties()).thenReturn(Collections.emptyMap());
                Mockito.when(context.loadTable("db", "events")).thenReturn(table);
                Mockito.when(context.promote()).thenReturn(resourceLease);
            }
            Mockito.when(externalCatalog.getExecutionAuthenticator()).thenReturn(authenticator);
            Mockito.when(externalCatalog.getId()).thenReturn(id);
            Mockito.when(externalCatalog.getName()).thenReturn("catalog_" + id);
        }
    }

    private static int opens(ManifestFile manifest) {
        AtomicInteger count = MANIFEST_OPENS.get(new Path(manifest.path()).toString());
        return count == null ? 0 : count.get();
    }

    private static void read(ManifestFile manifest, FileIO fileIO) throws IOException {
        try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, fileIO)) {
            Assert.assertTrue(reader.iterator().hasNext());
        }
    }

    public static class CountingFileSystem extends RawLocalFileSystem {
        @Override
        public FSDataInputStream open(Path path, int bufferSize) throws IOException {
            if (path.getName().equals("cache.avro")) {
                MANIFEST_OPENS.computeIfAbsent(path.toString(), ignored -> new AtomicInteger()).incrementAndGet();
            }
            return super.open(path, bufferSize);
        }
    }
}
