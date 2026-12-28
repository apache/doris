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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.IndexQuerySplit;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexWriter;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class PaimonGlobalIndexScanTest {
    @ParameterizedTest(name = "{0}, deferred={1}")
    @CsvSource({"btree,false", "btree,true", "bitmap,false", "bitmap,true"})
    public void indexedAndUncoveredRowsKeepTheirSnapshotAndReader(String indexType, boolean deferred,
            @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()));
                CatalogMetaCache cache = CatalogMetaCache.unmanaged()) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "indexed_values");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("payload", DataTypes.INT())
                    .column("events", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(3, "a", DataTypes.INT()))))
                    .option("data-evolution.nested-field.enabled", "false")
                    .option("bucket", "-1").option("row-tracking.enabled", "true")
                    .option("data-evolution.enabled", "true").option("scalar-index.search-mode", "full")
                    .option("global-index.query-in-reader.enabled", Boolean.toString(deferred)).build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            GenericArray events = new GenericArray(new Object[] {GenericRow.of(1)});
            commitRows(table, GenericRow.of(10, 1, events), GenericRow.of(20, 2, events), GenericRow.of(30, 3, events));
            PaimonMetaCacheCatalog cached = new PaimonMetaCacheCatalog(catalog, cache,
                    100, 3600, new Options(), true, System::nanoTime);
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()),
                    new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(cached));
            PaimonTableHandle handle = new PaimonTableHandle("db", "indexed_values",
                    Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> columns = Arrays.asList(new PaimonColumnHandle("id", 0),
                    new PaimonColumnHandle("payload", 1));
            ConnectorSession session = nativeSession();
            List<ConnectorScanRange> control = provider.planScan(session, request(handle, columns).build());
            Assertions.assertFalse(control.isEmpty());
            Assertions.assertTrue(control.stream().allMatch(range -> "PAIMON_RUST".equals(
                    range.getProperties().get("paimon.reader_type"))), "the unindexed control must exercise Rust");

            List<Split> initialSplits = table.newReadBuilder().newScan().plan().splits();
            Assertions.assertEquals(1, initialSplits.size());
            Range rowRange = GlobalIndexBuilderUtils.calcRowRange((DataSplit) initialSplits.get(0));
            SortedGlobalIndexWriter writer = new SortedGlobalIndexWriter(table, indexType)
                    .withIndexFields(Collections.singletonList("id"));
            List<InternalRow> keys = Arrays.asList(GenericRow.of(10, rowRange.from),
                    GenericRow.of(20, rowRange.from + 1), GenericRow.of(30, rowRange.from + 2));
            List<CommitMessage> messages = writer.buildForSinglePartition(rowRange, BinaryRow.EMPTY_ROW,
                    keys.iterator(), table.latestSnapshot().get().id());
            try (TableCommitImpl commit = table.newCommit("global-index-test")) {
                commit.commit(messages);
            }
            long indexedSnapshot = table.latestSnapshot().get().id();
            // This matching row has no index entry. FULL mode must include it while the
            // pinned older snapshot must still return only the original matching row.
            commitRows(table, GenericRow.of(10, 4, events));
            ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(10));
            assertIndexedRows(provider, session, table, handle, columns, filter, deferred, Arrays.asList(1, 4));
            ConnectorSession forced = nativeSession();
            forced.getSessionProperties().put("force_jni_scanner", "true");
            assertIndexedRows(provider, forced, table, handle, columns, filter, deferred, Arrays.asList(1, 4));
            PaimonTableHandle pinned = handle.withScanOptions(Collections.singletonMap(
                    CoreOptions.SCAN_SNAPSHOT_ID.key(), Long.toString(indexedSnapshot)));
            assertIndexedRows(provider, session, table, pinned, columns, filter, deferred,
                    Collections.singletonList(1));
            for (boolean nextDeferred : Arrays.asList(!deferred, deferred)) {
                FileStoreTable beforeRefresh = (FileStoreTable) cached.getTable(id);
                catalog.alterTable(id, Collections.singletonList(SchemaChange.setOption(
                        "global-index.query-in-reader.enabled", Boolean.toString(nextDeferred))), false);
                // External ALTER leaves Doris's cached table intact. REFRESH must change the
                // serialized split class without changing the visible rows.
                Assertions.assertSame(beforeRefresh, cached.getTable(id));
                assertIndexedRows(provider, session, beforeRefresh, handle, columns, filter,
                        !nextDeferred, Arrays.asList(1, 4));
                cached.invalidateTable(id);
                FileStoreTable afterRefresh = (FileStoreTable) cached.getTable(id);
                Assertions.assertNotSame(beforeRefresh, afterRefresh);
                assertIndexedRows(provider, session, afterRefresh, handle, columns, filter,
                        nextDeferred, Arrays.asList(1, 4));
            }
            // Both IndexQuerySplit and IndexedSplit must validate the underlying files.
            catalog.alterTable(id, SchemaChange.addColumn(new String[] {"events", "element", "b"},
                    DataTypes.INT(), null, null), false);
            catalog.alterTable(id, SchemaChange.dropColumn(new String[] {"events", "element", "a"}), false);
            cached.invalidateTable(id);
            ConnectorScanRequest nested = request(handle, List.of(new PaimonColumnHandle("events", 2)
                    .withLogicalReadPaths(Map.of(List.of("events"), false)))).filter(Optional.of(filter)).build();
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(nativeSession(), nested)).getMessage().contains("no common child"));
        }
    }

    private static void assertIndexedRows(PaimonScanPlanProvider provider, ConnectorSession session,
            FileStoreTable table, PaimonTableHandle handle, List<ConnectorColumnHandle> columns,
            ConnectorExpression filter, boolean deferred, List<Integer> expected) throws Exception {
        List<ConnectorScanRange> ranges = provider.planScan(session,
                request(handle, columns).filter(Optional.of(filter)).build());
        Assertions.assertFalse(ranges.isEmpty());
        List<Split> splits = new ArrayList<>();
        for (ConnectorScanRange range : ranges) {
            boolean rust = !deferred && !"true".equals(session.getSessionProperties().get("force_jni_scanner"));
            Assertions.assertEquals(rust ? "PAIMON_RUST" : "PAIMON_JNI", range.getProperties().get("paimon.reader_type"));
            byte[] bytes = Base64.getDecoder().decode(range.getProperties().get("paimon.split"));
            Split split = rust ? IndexedSplit.deserialize(new DataInputDeserializer(bytes))
                    : (Split) InstantiationUtil.deserializeObject(bytes, PaimonGlobalIndexScanTest.class.getClassLoader());
            Assertions.assertTrue(deferred ? split instanceof IndexQuerySplit : split instanceof IndexedSplit);
            splits.add(split);
        }
        List<Integer> actual = new ArrayList<>();
        try (RecordReader<InternalRow> reader = table.newReadBuilder()
                .withFilter(new PredicateBuilder(table.rowType()).equal(0, 10))
                .newRead().executeFilter().createReader(splits)) {
            reader.forEachRemaining(row -> {
                Assertions.assertEquals(10, row.getInt(0));
                actual.add(row.getInt(1));
            });
        }
        Collections.sort(actual);
        Assertions.assertEquals(expected, actual);
    }

    private static ConnectorScanRequest.Builder request(PaimonTableHandle handle,
            List<ConnectorColumnHandle> columns) {
        return ConnectorScanRequest.builder(handle, columns)
                .backendCapabilities(Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY));
    }

    private static ConnectorSession nativeSession() {
        Map<String, String> properties = new HashMap<>();
        properties.put("enable_paimon_rust_reader", "true");
        properties.put("enable_file_scanner_v2", "true");
        return new ConnectorSession() {
            @Override
            public String getQueryId() {
                return "global-index-query";
            }

            @Override
            public String getUser() {
                return "test-user";
            }

            @Override
            public String getTimeZone() {
                return "UTC";
            }

            @Override
            public String getLocale() {
                return "en_US";
            }

            @Override
            public long getCatalogId() {
                return 1L;
            }

            @Override
            public String getCatalogName() {
                return "paimon-test";
            }

            @Override
            public <T> T getProperty(String name, Class<T> type) {
                return null;
            }

            @Override
            public Map<String, String> getCatalogProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> getSessionProperties() {
                return properties;
            }
        };
    }

    private static void commitRows(Table table, InternalRow... rows) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            try (BatchTableCommit commit = builder.newCommit()) {
                commit.commit(write.prepareCommit());
            }
        }
    }
}
