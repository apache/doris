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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.iceberg.IcebergSchemaCacheValue;
import org.apache.doris.datasource.iceberg.IcebergSnapshotCacheValue;
import org.apache.doris.datasource.iceberg.IcebergUtils;
import org.apache.doris.datasource.metacache.CacheSpec;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonSysExternalTable;
import org.apache.doris.fs.FileSystemDirectoryLister;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.AnalysisInfo;
import org.apache.doris.statistics.AnalysisInfoBuilder;
import org.apache.doris.statistics.ExternalAnalysisTask;
import org.apache.doris.statistics.util.DBObjects;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.collect.HashBiMap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.MoreExecutors;
import mockit.Injectable;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;


/**
 * Test class for HMSExternalTable, focusing on view-related functionality
 */
public class HMSExternalTableTest {
    @Test
    public void testPaimonTableInHiveCatalog() throws Exception {
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        HMSExternalDatabase db = Mockito.mock(HMSExternalDatabase.class);
        HMSCachedClient client = Mockito.mock(HMSCachedClient.class);
        Mockito.when(catalog.getName()).thenReturn("mixed");
        Mockito.doReturn(catalog).when(db).getCatalog();
        Mockito.when(db.getFullName()).thenReturn("local_db");
        Mockito.when(db.getRemoteName()).thenReturn("remote_db");
        Mockito.doReturn(db).when(catalog).getDbOrAnalysisException("local_db");
        Mockito.when(catalog.getClient()).thenReturn(client);
        Table remote = new Table();
        StorageDescriptor descriptor = new StorageDescriptor();
        descriptor.setInputFormat("org.apache.paimon.hive.mapred.PaimonInputFormat");
        descriptor.setOutputFormat("org.apache.paimon.hive.mapred.PaimonOutputFormat");
        remote.setSd(descriptor);
        Mockito.when(client.getTable("remote_db", "remote_table")).thenReturn(remote);

        HMSExternalTable table = new HMSExternalTable(2L, "local_table", "remote_table", catalog, db);
        Assertions.assertEquals(HMSExternalTable.DLAType.PAIMON, table.getDlaType());
        Assertions.assertEquals("paimon", table.getMetaCacheEngine());
        org.apache.doris.nereids.exceptions.AnalysisException rejection = Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class,
                () -> HMSExternalTable.checkWriteTarget(table, "INSERT INTO"));
        Assertions.assertTrue(rejection.getMessage().contains("INSERT INTO on 'mixed.local_db.local_table'"));
        Assertions.assertFalse(rejection.getMessage().contains("remote_table"));
        PaimonExternalTable reader = (PaimonExternalTable) table.getReadTable();
        Assertions.assertSame(reader, table.getReadTable());
        Assertions.assertSame(catalog, reader.getCatalog());
        Assertions.assertSame(db, reader.getDatabase());
        Assertions.assertEquals(table.getId(), reader.getId());
        Assertions.assertEquals("local_table", GsonUtils.GSON.toJsonTree(reader).getAsJsonObject().get("name")
                .getAsString());
        Assertions.assertEquals("remote_table", reader.getRemoteName());
        Assertions.assertEquals("remote_db", reader.getRemoteDbName());
        Assertions.assertEquals("hms", reader.getPaimonCatalogType());
        Assertions.assertTrue(table.supportsLatestSnapshotPreload());
        Assertions.assertSame(reader, new PaimonSysExternalTable(reader, "snapshots").getSourceTable());

        AnalysisInfo info = new AnalysisInfoBuilder().build();
        try (MockedStatic<StatisticsUtil> statistics = Mockito.mockStatic(StatisticsUtil.class)) {
            statistics.when(() -> StatisticsUtil.convertIdToObjects(info.catalogId, info.dbId, info.tblId))
                    .thenReturn(new DBObjects(catalog, db, table));
            Assertions.assertEquals(ExternalAnalysisTask.class, table.createAnalysisTask(info).getClass());
        }

        Mockito.clearInvocations(db);
        reader.withMissingTableRepair(() -> true);
        Mockito.verify(db).observeTableLookup(Mockito.same(table));
        Mockito.verify(db, Mockito.never()).observeTableLookup(Mockito.same(reader));
    }

    @Test
    public void testPaimonRecognitionRequiresBothFormatsOnADataTable() {
        Table remote = new Table();
        remote.putToParameters("table_type", "PAIMON");
        Assertions.assertFalse(PaimonDlaTable.matches(remote));
        StorageDescriptor sd = new StorageDescriptor();
        remote.setSd(sd);
        sd.setInputFormat("org.apache.paimon.hive.mapred.PaimonInputFormat");
        Assertions.assertFalse(PaimonDlaTable.matches(remote));
        sd.setOutputFormat("org.apache.paimon.hive.mapred.PaimonOutputFormat");
        Assertions.assertTrue(PaimonDlaTable.matches(remote));
        remote.setViewExpandedText("select 1");
        Assertions.assertFalse(PaimonDlaTable.matches(remote));
        remote.unsetViewExpandedText();
        sd.setInputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat");
        Assertions.assertFalse(PaimonDlaTable.matches(remote));
    }

    @Test
    public void testPreloadInitializationAndShowCreateRepairOutsideTableMonitor() throws Exception {
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        HMSExternalDatabase database = Mockito.mock(HMSExternalDatabase.class);
        HMSCachedClient client = Mockito.mock(HMSCachedClient.class);
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getRemoteName()).thenReturn("db");
        Mockito.doReturn(database).when(catalog).getDbOrAnalysisException("db");
        Mockito.when(catalog.getClient()).thenReturn(client);
        HMSExternalTable table = new HMSExternalTable(2L, "t", "t", catalog, database);
        java.util.concurrent.atomic.AtomicInteger repairs = new java.util.concurrent.atomic.AtomicInteger();
        Mockito.when(database.observeTableLookup(table)).thenReturn(Optional.of(() -> {
            Assertions.assertFalse(Thread.holdsLock(table));
            repairs.incrementAndGet();
        }));
        RuntimeException missing = new RuntimeException(
                new org.apache.hadoop.hive.metastore.api.NoSuchObjectException("missing"));
        Mockito.when(client.getTable("db", "t")).thenThrow(missing);
        Assertions.assertSame(missing, Assertions.assertThrows(RuntimeException.class,
                table::supportsLatestSnapshotPreload));
        Assertions.assertEquals(1, repairs.get());
        Assertions.assertSame(missing, Assertions.assertThrows(RuntimeException.class, table::getCreateTableSql));
        Assertions.assertEquals(2, repairs.get());
    }

    @Test
    public void testBinaryPartitionKeepsLegacyTextMapping() throws Exception {
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        HMSCachedClient client = Mockito.mock(HMSCachedClient.class);
        Mockito.when(catalog.getClient()).thenReturn(client);
        Table remote = new Table();
        remote.setPartitionKeys(Collections.singletonList(
                new FieldSchema("part_key", "binary", "")));
        Mockito.when(client.getTable(Mockito.anyString(), Mockito.anyString())).thenReturn(remote);
        HMSExternalDatabase database = new HMSExternalDatabase(catalog, 1L, "db", "db");
        HMSExternalTable binaryTable = new HMSExternalTable(2L, "tbl", "tbl", catalog, database);
        Column partition = new Column("part_key",
                ScalarType.createVarbinaryType(16));
        Column data = new Column("payload", ScalarType.createVarbinaryType(16));
        List<Column> partitions = Deencapsulation.invoke(binaryTable, "initPartitionColumns",
                Lists.newArrayList(data, partition));
        Assertions.assertTrue(partitions.get(0).getType().isVarchar());
        Assertions.assertEquals(PrimitiveType.VARBINARY, data.getType().getPrimitiveType());
        // Existing HMS partition names must still materialize as text, without hex reinterpretation.
        Assertions.assertEquals("plain_partition", new PartitionValue("plain_partition")
                .getValue(partitions.get(0).getType()).getStringValue());
    }

    private TestHMSExternalTable table;
    private static final String TEST_VIEW_TEXT = "SELECT * FROM test_table";
    private static final String TEST_EXPANDED_VIEW = "/* Presto View */";

    // Real example of a Presto View definition
    private static final String PRESTO_VIEW_ORIGINAL = "/* Presto View: eyJvcmlnaW5hbFNxbCI6IlNFTEVDVFxuICBkZXBhcnRtZW50XG4sIGxlbmd0aChkZXBhcnRtZW50KSBkZXBhcnRtZW50X2xlbmd0aFxuLCBkYXRlX3RydW5jKCd5ZWFyJywgaGlyZV9kYXRlKSB5ZWFyXG5GUk9NXG4gIGVtcGxveWVlc1xuIiwiY2F0YWxvZyI6ImhpdmUiLCJzY2hlbWEiOiJtbWNfaGl2ZSIsImNvbHVtbnMiOlt7Im5hbWUiOiJkZXBhcnRtZW50IiwidHlwZSI6InZhcmNoYXIifSx7Im5hbWUiOiJkZXBhcnRtZW50X2xlbmd0aCIsInR5cGUiOiJiaWdpbnQifSx7Im5hbWUiOiJ5ZWFyIiwidHlwZSI6ImRhdGUifV0sIm93bmVyIjoidHJpbm8vbWFzdGVyLTEtMS5jLTA1OTYxNzY2OThiZDRkMTcuY24tYmVpamluZy5lbXIuYWxpeXVuY3MuY29tIiwicnVuQXNJbnZva2VyIjpmYWxzZX0= */";

    // Expected SQL query after decoding and parsing
    private static final String EXPECTED_SQL = "SELECT\n  department\n, length(department) department_length\n, date_trunc('year', hire_date) year\nFROM\n  employees\n";

    @Injectable
    private HMSExternalCatalog mockCatalog;

    private HMSExternalDatabase mockDb;

    @BeforeEach
    public void setUp() {
        // Create a mock database with minimal required functionality
        mockDb = new HMSExternalDatabase(mockCatalog, 1L, "test_db", "remote_test_db") {
            @Override
            public String getFullName() {
                return "test_catalog.test_db";
            }
        };

        table = new TestHMSExternalTable(mockCatalog, mockDb);
    }

    @Test
    public void testGetViewText_Normal() {
        // Test regular view text retrieval
        table.setViewOriginalText(TEST_VIEW_TEXT);
        table.setViewExpandedText(TEST_VIEW_TEXT);
        Assertions.assertEquals(TEST_VIEW_TEXT, table.getViewText());
    }

    @Test
    public void testGetViewText_PrestoView() {
        // Test Presto view parsing including base64 decode and JSON extraction
        table.setViewOriginalText(PRESTO_VIEW_ORIGINAL);
        table.setViewExpandedText(TEST_EXPANDED_VIEW);
        Assertions.assertEquals(EXPECTED_SQL, table.getViewText());
    }

    @Test
    public void testGetViewText_InvalidPrestoView() {
        // Test handling of invalid Presto view definition
        String invalidPrestoView = "/* Presto View: invalid_base64_content */";
        table.setViewOriginalText(invalidPrestoView);
        table.setViewExpandedText(TEST_EXPANDED_VIEW);
        Assertions.assertEquals(invalidPrestoView, table.getViewText());
    }

    @Test
    public void testGetViewText_EmptyExpandedView() {
        // Test handling of empty expanded view text
        table.setViewOriginalText(TEST_VIEW_TEXT);
        table.setViewExpandedText("");
        Assertions.assertEquals(TEST_VIEW_TEXT, table.getViewText());
    }

    @Test
    public void testHiveScanSelectionStaysDeferredWhilePreloadMaterializesFullView() throws Exception {
        HMSExternalTable hiveTable = Mockito.mock(HMSExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Column partitionColumn = new Column("day", Type.INT, true);
        PartitionItem partitionItem = new ListPartitionItem(Collections.singletonList(
                PartitionKey.createListPartitionKeyWithTypes(
                        Collections.singletonList(new PartitionValue("1")),
                        Collections.singletonList(Type.INT), true)));
        Map<String, PartitionItem> partitionItems = ImmutableMap.of("day=1", partitionItem);
        HiveExternalMetaCache.HivePartitionValues partitionValues =
                new HiveExternalMetaCache.HivePartitionValues(
                        ImmutableMap.of(1L, partitionItem),
                        HashBiMap.create(ImmutableMap.of("day=1", 1L)),
                        ImmutableMap.of(1L, Collections.singletonList("1")));
        partitionValues.rebuildSortedPartitionRangesForPublication();
        Mockito.doReturn(HMSExternalTable.DLAType.HIVE).when(hiveTable).getDlaType();
        Mockito.doReturn(Collections.singletonList(partitionColumn))
                .when(hiveTable).getPartitionColumns(Mockito.any());
        Mockito.doReturn(partitionValues).when(hiveTable).getHivePartitionValues(Mockito.any());

        Assertions.assertSame(SelectedPartitions.DEFERRED_PARTITION_PRUNING,
                hiveTable.initSelectedPartitions(Optional.empty()));
        Mockito.verify(hiveTable, Mockito.never()).getHivePartitionValues(Mockito.any());

        SelectedPartitions preloaded = hiveTable.preloadPartitionView(Optional.empty());
        Assertions.assertEquals(1, preloaded.totalPartitionNum);
        Assertions.assertEquals(partitionItems, preloaded.selectedPartitions);
        Assertions.assertSame(partitionValues.getSortedPartitionRanges().get(),
                preloaded.getSortedPartitionRanges().get());
        Mockito.verify(hiveTable).getHivePartitionValues(Optional.empty());
    }

    @Test
    public void testPartitionKeyHiveTypesRetainNativeMetastoreTypes() {
        Table remoteTable = new Table();
        remoteTable.setPartitionKeys(Lists.newArrayList(
                new org.apache.hadoop.hive.metastore.api.FieldSchema("s", "string", ""),
                new org.apache.hadoop.hive.metastore.api.FieldSchema("c", "char(10)", ""),
                new org.apache.hadoop.hive.metastore.api.FieldSchema("v", "varchar(10)", ""),
                new org.apache.hadoop.hive.metastore.api.FieldSchema("b", "binary", "")));

        Assertions.assertEquals(ImmutableMap.of(
                        "s", "string", "c", "char(10)", "v", "varchar(10)", "b", "binary"),
                HMSExternalTable.partitionKeyHiveTypes(remoteTable));
    }

    private Table buildRemoteTableWithInputFormat(String inputFormatName) {
        SerDeInfo serDeInfo = new SerDeInfo();
        serDeInfo.setSerializationLib("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe");
        StorageDescriptor sd = new StorageDescriptor();
        sd.setInputFormat(inputFormatName);
        sd.setSerdeInfo(serDeInfo);
        Table remoteTable = new Table();
        remoteTable.setSd(sd);
        return remoteTable;
    }

    @Test
    public void testOnlyExplicitAnalyzeListsFilesAndRetainsItsKnownRowCount() throws Exception {
        long catalogId = 100L;
        String localDbName = "test_db";
        String partitionValue = "2026-05-21";
        String inputFormat = "org.apache.hadoop.mapred.TextInputFormat";
        String partitionLocation = "file:///tmp/doris_hms_row_count_cache/dt=2026-05-21";

        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        HMSExternalDatabase db = Mockito.mock(HMSExternalDatabase.class);
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        Mockito.when(catalog.getName()).thenReturn("test_catalog");
        Mockito.when(catalog.getProperties()).thenReturn(ImmutableMap.of());
        Mockito.when(db.getFullName()).thenReturn(localDbName);

        Table remoteTable = buildRemoteTableWithInputFormat(inputFormat);
        remoteTable.setParameters(ImmutableMap.of());
        TestHMSExternalTableForMetaCache table = new TestHMSExternalTableForMetaCache(
                catalog, db, remoteTable, partitionValue);
        Deencapsulation.setField(table, "dlaType", HMSExternalTable.DLAType.HIVE);

        List<HivePartition> partitions = Collections.singletonList(new HivePartition(
                null, false, inputFormat, partitionLocation, Collections.singletonList(partitionValue),
                Collections.emptyMap()));
        HiveExternalMetaCache.FileCacheValue fileCacheValue = new HiveExternalMetaCache.FileCacheValue();
        HiveExternalMetaCache.HiveFileStatus status = new HiveExternalMetaCache.HiveFileStatus();
        status.setLength(128L);
        fileCacheValue.getFiles().add(status);
        status.setPath(LocationPath.of(partitionLocation + "/data"));
        HiveExternalMetaCache hiveCache = Mockito.mock(HiveExternalMetaCache.class);
        Mockito.when(hiveCache.getAllPartitionsWithCache(Mockito.eq(table), Mockito.anyList()))
                .thenReturn(partitions);
        Mockito.when(hiveCache.getAllPartitionsWithoutCache(Mockito.eq(table), Mockito.anyList()))
                .thenReturn(partitions);

        Env env = Mockito.mock(Env.class);
        ExternalMetaCacheMgr extMetaCacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(extMetaCacheMgr);
        Mockito.when(extMetaCacheMgr.hive(catalogId)).thenReturn(hiveCache);
        ExecutorService executor = MoreExecutors.newDirectExecutorService();
        MetaCacheEntry<HiveExternalMetaCache.FileCacheKey, HiveExternalMetaCache.FileCacheValue> files =
                new MetaCacheEntry<>("files", key -> null, CacheSpec.of(true, 600, 10), executor);
        MetaCacheEntry<HiveExternalMetaCache.FileCacheKey, Long> sizes =
                new MetaCacheEntry<>("sizes", key -> null, CacheSpec.of(true, 600, 10), executor);
        HiveExternalMetaCache.FileCacheKey key = new HiveExternalMetaCache.FileCacheKey(
                catalogId, table.getId(), partitionLocation, inputFormat, Collections.singletonList(partitionValue));
        HiveFileListingCache listing = new HiveFileListingCache(files, sizes, 1 << 20, 1 << 20);
        Mockito.when(hiveCache.getCachedFileSize(partitions)).thenAnswer(call -> {
            Long size = sizes.peekIfPresent(key);
            return size == null ? -1L : size;
        });
        Mockito.when(hiveCache.openFiles(Mockito.eq(partitions.get(0)), Mockito.eq(true),
                Mockito.any(FileSystemDirectoryLister.class), Mockito.eq(table), Mockito.any()))
                .thenAnswer(call -> listing.open(key, () -> HiveFileIterator.of(fileCacheValue), () -> false));
        ExternalRowCountCache rowCounts = new ExternalRowCountCache(executor);
        Mockito.when(extMetaCacheMgr.getRowCountCache()).thenReturn(rowCounts);


        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<StatisticsUtil> mockedStats = Mockito.mockStatic(StatisticsUtil.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedStats.when(() -> StatisticsUtil.findTable(catalogId, table.getDbId(), table.getId()))
                    .thenReturn(table);
            Assertions.assertEquals(-1L, table.fetchRowCountWithMetaCache(true));
            Assertions.assertEquals(-1L, table.fetchRowCount());
            Assertions.assertEquals(-1L, table.getRowCount());
            Assertions.assertEquals(-1L, rowCounts.getCachedRowCountIfPresent(
                    catalogId, table.getDbId(), table.getId()));
            Mockito.verify(hiveCache, Mockito.never()).openFiles(Mockito.any(), Mockito.anyBoolean(),
                    Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.verify(hiveCache, Mockito.never()).getFilesByPartitions(Mockito.anyList(), Mockito.anyBoolean(),
                    Mockito.anyBoolean(), Mockito.any(), Mockito.any());

            Assertions.assertEquals(32L, table.getRowCountForAnalyze());
            Assertions.assertEquals(128L, sizes.peekIfPresent(key));
            sizes.invalidateAll();
            Assertions.assertEquals(32L, table.getRowCount(),
                    "Known analysis rows must survive missing summaries or a different partition sample");
            Mockito.verify(hiveCache, Mockito.times(1)).openFiles(Mockito.any(), Mockito.anyBoolean(),
                    Mockito.any(), Mockito.any(), Mockito.any());
            // A complete list hit cannot reconstruct the independently evicted summary. The
            // explicit row-result publication must still replace the previously cached UNKNOWN.
            Deencapsulation.invoke(rowCounts, "invalidateTable", catalogId, table.getDbId(), table.getId());
            Assertions.assertEquals(-1L, table.getRowCount());
            Assertions.assertEquals(32L, table.getRowCountForAnalyze());
            Assertions.assertNull(sizes.peekIfPresent(key));
            Assertions.assertNotNull(files.peekIfPresent(key));
            Assertions.assertEquals(32L, table.getRowCount());
        } finally {
            files.close();
            sizes.close();
            executor.shutdownNow();
        }
    }

    @Test
    public void testIcebergSchemaAndColumnWithoutConnectContextUseScopedSnapshotProjection() {
        ConnectContext.remove();
        Deencapsulation.setField(table, "dlaType", HMSExternalTable.DLAType.ICEBERG);
        Column column = new Column("id", PrimitiveType.INT);
        IcebergSchemaCacheValue schemaValue = new IcebergSchemaCacheValue(
                Lists.newArrayList(column), Lists.newArrayList());
        IcebergSnapshotCacheValue snapshotValue = Mockito.mock(IcebergSnapshotCacheValue.class);
        org.apache.iceberg.Table icebergTable = Mockito.mock(org.apache.iceberg.Table.class);
        Mockito.when(snapshotValue.getIcebergTable()).thenReturn(Optional.of(icebergTable));

        try (MockedStatic<IcebergUtils> icebergUtils = Mockito.mockStatic(
                IcebergUtils.class, Mockito.CALLS_REAL_METHODS)) {
            icebergUtils.when(() -> IcebergUtils.getSchemaCacheValue(table, snapshotValue))
                    .thenReturn(schemaValue);
            icebergUtils.when(() -> IcebergUtils.withSnapshotCacheValue(
                            Mockito.eq(Optional.empty()), Mockito.eq(table),
                            Mockito.<Function<IcebergSnapshotCacheValue, IcebergSchemaCacheValue>>any()))
                    .thenAnswer(invocation -> {
                        Function<IcebergSnapshotCacheValue, IcebergSchemaCacheValue> action =
                                invocation.getArgument(2);
                        return action.apply(snapshotValue);
                    });

            Assertions.assertEquals(Lists.newArrayList(column), table.getFullSchema());
            Assertions.assertSame(column, table.getColumn("ID"));
        }
    }

    private static class TestHMSExternalTableWithRemote extends HMSExternalTable {
        private final Table remoteTable;

        public TestHMSExternalTableWithRemote(HMSExternalCatalog catalog,
                HMSExternalDatabase db, Table remoteTable) {
            super(1L, "test_table", "test_table", catalog, db);
            this.remoteTable = remoteTable;
        }

        @Override
        public Table getRemoteTable() {
            return remoteTable;
        }

        @Override
        protected synchronized void makeSureInitialized() {
            this.objectCreated = true;
        }
    }

    private static class TestHMSExternalTableForMetaCache extends TestHMSExternalTableWithRemote {
        private final Column dataColumn = new Column("c1", Type.INT);
        private final Column partitionColumn = new Column("dt", Type.VARCHAR);
        private final HiveExternalMetaCache.HivePartitionValues partitionValues;

        public TestHMSExternalTableForMetaCache(HMSExternalCatalog catalog, HMSExternalDatabase db,
                Table remoteTable, String partitionValue) throws Exception {
            super(catalog, db, remoteTable);
            PartitionKey partitionKey = PartitionKey.createListPartitionKeyWithTypes(
                    Lists.newArrayList(new org.apache.doris.analysis.PartitionValue(partitionValue)),
                    Lists.newArrayList(Type.VARCHAR),
                    true);
            PartitionItem partitionItem = new ListPartitionItem(Lists.newArrayList(partitionKey));
            long partitionId = 1L;
            Map<Long, PartitionItem> idToPartitionItem = ImmutableMap.of(partitionId, partitionItem);
            this.partitionValues = new HiveExternalMetaCache.HivePartitionValues(
                    idToPartitionItem,
                    HashBiMap.create(ImmutableMap.of("dt=" + partitionValue, partitionId)),
                    ImmutableMap.of(partitionId, Collections.singletonList(partitionValue)));
        }

        @Override
        public List<Column> getFullSchema() {
            return Lists.newArrayList(dataColumn, partitionColumn);
        }

        @Override
        public boolean isView() {
            return false;
        }

        @Override
        public List<Type> getPartitionColumnTypes(java.util.Optional<org.apache.doris.datasource.mvcc.MvccSnapshot>
                snapshot) {
            return Collections.singletonList(Type.VARCHAR);
        }

        @Override
        public List<Column> getPartitionColumns() {
            return Collections.singletonList(partitionColumn);
        }

        @Override
        public List<Column> getPartitionColumns(java.util.Optional<org.apache.doris.datasource.mvcc.MvccSnapshot>
                snapshot) {
            return Collections.singletonList(partitionColumn);
        }

        @Override
        public HiveExternalMetaCache.HivePartitionValues getHivePartitionValues(
                java.util.Optional<org.apache.doris.datasource.mvcc.MvccSnapshot> snapshot) {
            return partitionValues;
        }
    }

    /**
     * Test implementation of HMSExternalTable that allows setting view texts
     * Uses parent's getViewText() implementation for actual testing
     */
    private static class TestHMSExternalTable extends HMSExternalTable {
        private String viewExpandedText;
        private String viewOriginalText;

        public TestHMSExternalTable(HMSExternalCatalog catalog, HMSExternalDatabase db) {
            super(1L, "test_table", "test_table", catalog, db);
        }

        @Override
        public String getViewExpandedText() {
            return viewExpandedText;
        }

        @Override
        public String getViewOriginalText() {
            return viewOriginalText;
        }

        public void setViewExpandedText(String viewExpandedText) {
            this.viewExpandedText = viewExpandedText;
        }

        public void setViewOriginalText(String viewOriginalText) {
            this.viewOriginalText = viewOriginalText;
        }

        @Override
        protected synchronized void makeSureInitialized() {
            this.objectCreated = true;
        }
    }
}
