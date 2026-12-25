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

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.search.ConnectorSearch;
import org.apache.doris.connector.spi.search.ConnectorSearchFilter;
import org.apache.doris.connector.spi.search.ConnectorSearchFunction;
import org.apache.doris.connector.spi.search.ConnectorSearchLazyMaterialization;
import org.apache.doris.connector.spi.search.ConnectorSearchOps;
import org.apache.doris.connector.spi.search.ConnectorSearchRequest;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class PaimonConnectorSearchTest {
    @Test
    public void publicSearchPinsTheSchemaAndPreparesNativeRangeBounds(@TempDir Path warehouse) throws Exception {
        try (Fixture fixture = new Fixture(warehouse, true)) {
            ConnectorSearchOps operations = fixture.metadata;
            ConnectorSearch search = operations.prepareSearch(new SearchSession(true), fixture.handle,
                    request("top_k", "5", "offset", "2", "filter", "id > 0", "prefilter", "true"));
            Assertions.assertEquals(Arrays.asList("id", "embedding", "_distance"), search.getColumns().stream()
                    .map(column -> column.getName()).collect(Collectors.toList()));
            Assertions.assertEquals(5, search.getTopK());
            Assertions.assertEquals(2, search.getOffset());
            Assertions.assertEquals(ConnectorSearchLazyMaterialization.NONE, search.getLazyMaterialization());
            Assertions.assertFalse(search.isWhereFiltersCandidates());
            Assertions.assertEquals(ConnectorSearchFilter.Placement.BEFORE_SEARCH,
                    search.getEngineFilter().get().getPlacement());
            Assertions.assertTrue(search.getVectorSearch().get().getRequest().isSetPaimonOptions());
            Assertions.assertEquals(7,
                    search.getVectorSearch().get().getRequest().getSearchQuery().getVectorSearch().getTopK());
            Assertions.assertTrue(PaimonScanParams.boundSchemaId(
                    ((PaimonTableHandle) search.getScanHandle()).getScanOptions()).isPresent());

            ConnectorComparison predicate = new ConnectorComparison(ConnectorComparison.Operator.GT,
                    new ConnectorColumnRef("id", ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(0));
            ConnectorSearch filtered = operations.applyFilter(new SearchSession(true), search, predicate);
            Assertions.assertSame(predicate, filtered.getVectorSearch().get().getFilter().get());
            Assertions.assertEquals(search.getTopK(), filtered.getTopK());
            Assertions.assertEquals(search.getOffset(), filtered.getOffset());
            Assertions.assertEquals(search.getColumns(), filtered.getColumns());
            Assertions.assertSame(search.getScanHandle(), filtered.getScanHandle());
            Assertions.assertFalse(search.getVectorSearch().get().getFilter().isPresent());
        }
    }

    @Test
    public void backendCapabilityAndPrefilterEligibilityRemainMandatory(@TempDir Path warehouse) throws Exception {
        try (Fixture fixture = new Fixture(warehouse, true)) {
            Assertions.assertThrows(DorisConnectorException.class, () -> fixture.metadata.prepareSearch(
                    new SearchSession(false), fixture.handle, request()));
            ConnectorSearch search = fixture.metadata.prepareSearch(new SearchSession(true), fixture.handle, request());
            ConnectorComparison unsupported = new ConnectorComparison(ConnectorComparison.Operator.GT,
                    new ConnectorColumnRef("embedding", ConnectorType.of("DOUBLE")), ConnectorLiteral.ofLong(0));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> fixture.metadata.applyFilter(new SearchSession(true), search, unsupported));
        }
    }

    @Test
    public void pinnedColumnHandlesKeepOldNamesWithoutASourceCatalogRelation(@TempDir Path warehouse) throws Exception {
        try (Fixture fixture = new Fixture(warehouse, false)) {
            SearchSession session = new SearchSession(true);
            ConnectorMvccSnapshot snapshot = fixture.metadata.beginQuerySnapshot(session, fixture.handle).get();
            PaimonTableHandle pinned = (PaimonTableHandle) fixture.metadata.applySnapshot(
                    session, fixture.handle, snapshot);
            fixture.catalog.alterTable(Identifier.create("db", "t"),
                    Collections.singletonList(SchemaChange.renameColumn("old_name", "new_name")), false);
            Assertions.assertTrue(fixture.metadata.getColumnHandles(session, fixture.handle).containsKey("new_name"));
            Assertions.assertTrue(fixture.metadata.getColumnHandles(session, pinned).containsKey("old_name"));
            Assertions.assertFalse(fixture.metadata.getColumnHandles(session, pinned).containsKey("new_name"));
        }
    }

    @Test
    public void tagSearchKeepsReadingAfterItsSnapshotFileExpires(@TempDir Path warehouse) throws Exception {
        try (Fixture fixture = new Fixture(warehouse, true)) {
            FileStoreTable table = (FileStoreTable) fixture.catalog.getTable(Identifier.create("db", "t"));
            // The fixture tests tag resolution in FULL mode, without the optional ANN index-building plugin.
            List<Long> snapshots = new ArrayList<>();
            try (IOManager io = IOManager.create(warehouse.resolve("spill").toString())) {
                for (long id = 1; id <= 2; id++) {
                    BatchWriteBuilder writer = table.copy(Collections.singletonMap("pk-vector.index.columns", null))
                            .newBatchWriteBuilder();
                    try (BatchTableWrite write = writer.newWrite().withIOManager(io);
                            BatchTableCommit commit = writer.newCommit()) {
                        write.write(GenericRow.of(id, BinaryVector.fromPrimitiveArray(new float[] {0, 0})));
                        commit.commit(write.prepareCommit());
                    }
                    snapshots.add(table.snapshotManager().latestSnapshotId());
                }
            }
            // A write may create several snapshots; select the completed first write, not an initial empty one.
            long retainedSnapshot = snapshots.get(0);
            Assertions.assertTrue(snapshots.get(1) > retainedSnapshot);
            table.createTag("retained", retainedSnapshot);
            table.snapshotManager().deleteSnapshot(retainedSnapshot);
            Assertions.assertFalse(table.snapshotManager().snapshotExists(retainedSnapshot));
            SearchSession session = new SearchSession(true);
            ConnectorSearch search = fixture.metadata.prepareSearch(session, fixture.handle,
                    request("tag", "retained", "use_index", "false"));
            PaimonTableHandle handle = (PaimonTableHandle) search.getScanHandle();
            Assertions.assertEquals("retained", handle.getScanOptions().get("scan.tag-name"));
            Assertions.assertFalse(handle.getScanOptions().containsKey("scan.snapshot-id"),
                    "a numeric selector would read the expired snapshot file instead of the retained tag");
            Assertions.assertTrue(fixture.metadata.getColumnHandles(session, handle).keySet()
                    .containsAll(Set.of("id", "embedding")));
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()),
                    new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(fixture.catalog));
            TableScan.Plan plan = provider.tables.resolveScanTable(handle).newReadBuilder().newScan().plan();
            Assertions.assertFalse(plan.splits().isEmpty(),
                    "the resolved search handle must still plan the tag's data");
            Assertions.assertEquals(retainedSnapshot, ((DataSplit) plan.splits().get(0)).snapshotId(),
                    "the tag must select its original data instead of the newer snapshot");
        }
    }

    private static ConnectorSearchRequest request(String... options) {
        Map<String, String> args = new HashMap<>();
        args.put("column", "embedding");
        args.put("query_vector", "[0, 0]");
        for (int i = 0; i < options.length; i += 2) {
            args.put(options[i], options[i + 1]);
        }
        return new ConnectorSearchRequest(ConnectorSearchFunction.VECTOR_SEARCH, args, Collections.emptySet());
    }

    private static final class Fixture implements AutoCloseable {
        private final Catalog catalog;
        private final PaimonConnectorMetadata metadata;
        private final PaimonTableHandle handle;

        private Fixture(Path warehouse, boolean vector) throws Exception {
            catalog = new FileSystemCatalog(LocalFileIO.create(), new org.apache.paimon.fs.Path(warehouse.toUri()));
            catalog.createDatabase("db", false);
            Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.BIGINT().notNull());
            if (vector) {
                schema.column("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT())).primaryKey("id")
                        .option("bucket", "1").option("file.format", "parquet")
                        .option("deletion-vectors.enabled", "true")
                        .option("pk-vector.index.columns", "embedding")
                        .option("fields.embedding.pk-vector.index.type", "ivf-rq")
                        .option("fields.embedding.pk-vector.distance.metric", "l2");
            } else {
                schema.column("old_name", DataTypes.INT());
            }
            catalog.createTable(Identifier.create("db", "t"), schema.build(), false);
            metadata = new PaimonConnectorMetadata(new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog),
                    PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
            handle = (PaimonTableHandle) metadata.getTableHandle(new SearchSession(true), "db", "t").get();
        }

        @Override
        public void close() throws Exception {
            catalog.close();
        }
    }

    private static final class SearchSession implements ConnectorSession {
        private final boolean backend;

        private SearchSession(boolean backend) {
            this.backend = backend;
        }

        @Override
        public Set<String> getBackendCapabilities() {
            return backend ? Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY) : Collections.emptySet();
        }

        @Override
        public Map<String, String> getSessionProperties() {
            return Collections.singletonMap("enable_paimon_rust_reader", "true");
        }

        @Override
        public String getQueryId() {
            return "search-test";
        }

        @Override
        public String getUser() {
            return "reader";
        }

        @Override
        public String getTimeZone() {
            return "Asia/Shanghai";
        }

        @Override
        public String getLocale() {
            return "en_US";
        }

        @Override
        public long getCatalogId() {
            return 1;
        }

        @Override
        public String getCatalogName() {
            return "paimon";
        }

        @Override
        public <T> T getProperty(String name, Class<T> type) {
            return null;
        }

        @Override
        public Map<String, String> getCatalogProperties() {
            return Collections.emptyMap();
        }
    }
}
