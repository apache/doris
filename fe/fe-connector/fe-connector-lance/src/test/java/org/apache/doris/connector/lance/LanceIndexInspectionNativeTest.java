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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.index.ConnectorIndex;
import org.apache.doris.connector.spi.index.ConnectorIndexOps;
import org.apache.doris.connector.spi.metadatatable.ConnectorMetadataTableFunction;
import org.apache.doris.connector.spi.metadatatable.ConnectorMetadataTableOps;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.FragmentMetadata;
import org.lance.FragmentOperation;
import org.lance.Session;
import org.lance.WriteParams;
import org.lance.index.Index;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.namespace.model.DescribeTableResponse;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;

/**
 * SHOW INDEX rows and {@code lance_index_entries()} rows of a real dataset, read through a filesystem catalog's
 * connector: a dataset written here, with a struct column whose child name needs quoting and two BTREE indexes.
 */
class LanceIndexInspectionNativeTest {

    @TempDir
    Path warehouse;

    private String uri;
    private LanceConnector connector;

    @BeforeEach
    void writeIndexedDataset() {
        LanceNativeTestSupport.requireNativeLibraries();
        uri = warehouse.resolve("indexed.lance").toString();
        writeRows(uri);
        try (Dataset writer = Dataset.open(uri)) {
            writer.createIndex(Collections.singletonList("name"), IndexType.BTREE, Optional.of("name_idx"),
                    IndexParams.builder().setScalarIndexParams(ScalarIndexParams.create("btree")).build(), true);
            writer.createIndex(Collections.singletonList("id"), IndexType.BTREE, Optional.of("id_idx"),
                    IndexParams.builder().setScalarIndexParams(ScalarIndexParams.create("btree")).build(), true);
        }
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "lance");
        properties.put("warehouse", warehouse.toString());
        connector = (LanceConnector) new LanceConnectorProvider().create(properties, new LanceTestContext());
    }

    @AfterEach
    void closeCatalog() {
        if (connector != null) {
            connector.close();
        }
    }

    @Test
    void columnPathsNameNestedFieldsAndQuoteTheSegmentsThatNeedIt() {
        Map<Integer, String> paths;
        try (Dataset dataset = Dataset.open(uri)) {
            paths = LanceIndexInspection.buildFieldNamesById(dataset.getLanceSchema().fields());
        }
        Assertions.assertEquals(new TreeSet<>(Arrays.asList("id", "name", "attributes",
                "attributes.`child.with.dot`", "attributes.plain")), new TreeSet<>(paths.values()));
    }

    @Test
    void showIndexListsTheUserIndexesOfTheNewestVersionByName() {
        LanceTestSession session = new LanceTestSession();
        ConnectorMetadata metadata = connector.getMetadata(session);
        ConnectorTableHandle table = metadata.getTableHandle(session, "default", "indexed").get();

        List<ConnectorIndex> indexes = ((ConnectorIndexOps) metadata).listIndexes(session, table);

        Assertions.assertEquals(2, indexes.size(), indexes.toString());
        Assertions.assertEquals("id_idx", indexes.get(0).getName());
        Assertions.assertEquals(Collections.singletonList("id"), indexes.get(0).getColumns());
        Assertions.assertEquals("BTree", indexes.get(0).getIndexType());
        Assertions.assertEquals("{}", indexes.get(0).getProperties());
        Assertions.assertEquals("name_idx", indexes.get(1).getName());
        Assertions.assertEquals(Collections.singletonList("name"), indexes.get(1).getColumns());
    }

    @Test
    void indexEntriesAreThePhysicalEntriesOfTheNewestVersion() {
        List<List<Object>> expected = new ArrayList<>();
        try (Dataset dataset = Dataset.open(uri)) {
            for (Index index : dataset.getIndexes()) {
                expected.add(Arrays.asList("lance_test", "visible_db", "visible_table", index.name(),
                        index.uuid().toString(), index.datasetVersion()));
            }
        }
        expected.sort(Comparator.comparing((List<Object> row) -> (String) row.get(3))
                .thenComparing(row -> (String) row.get(4)));
        LanceTestSession session = new LanceTestSession();
        ConnectorMetadata metadata = connector.getMetadata(session);
        ConnectorTableHandle table = metadata.getTableHandle(session, "default", "indexed").get();

        List<List<Object>> rows = ((ConnectorMetadataTableOps) metadata).listMetadataTableRows(session,
                "lance_index_entries", table, "visible_db", "visible_table", Collections.emptyMap());

        Assertions.assertEquals(expected, rows);
        Assertions.assertEquals(Arrays.asList("id_idx", "name_idx"),
                Arrays.asList(rows.get(0).get(3), rows.get(1).get(3)));
        Assertions.assertTrue((Long) rows.get(0).get(5) >= 1L, rows.toString());
    }

    @Test
    void bothIndexReadsUseTheNewRegistrationWhileOrdinaryMetadataStillHasACachedUri() {
        String replacementUri = warehouse.resolve("replacement.lance").toString();
        writeRows(replacementUri);
        try (Dataset writer = Dataset.open(replacementUri)) {
            writer.createIndex(Collections.singletonList("id"), IndexType.BTREE, Optional.of("replacement_idx"),
                    IndexParams.builder().setScalarIndexParams(ScalarIndexParams.create("btree")).build(), true);
        }
        FakeLanceNamespace namespace = new FakeLanceNamespace()
                .describing(new DescribeTableResponse().tableUri(uri));
        FakeResourceFactory resources = new FakeResourceFactory();
        resources.nextNamespace = () -> namespace;
        resources.nextSession = () -> Session.builder().metadataCacheSizeBytes(1024 * 1024)
                .indexCacheSizeBytes(1024 * 1024).build();
        LanceCatalogProperties properties = LanceCatalogProperties.of(Map.of("type", "lance",
                "warehouse", warehouse.toString()));
        LanceMetadataMetrics metrics = new LanceMetadataMetrics();
        try (LanceCatalogClient client = new LanceCatalogClient(properties, Collections::emptyList,
                () -> 16L * 1024 * 1024, resources, () -> 0L)) {
            LanceTableMetadata cached = client.loadTableMetadata("default", "indexed", LanceRefSelector.latest(),
                    metrics);
            Assertions.assertEquals(uri, cached.getAccess().getDatasetUri());
            namespace.describing(new DescribeTableResponse().tableUri(replacementUri));

            List<ConnectorIndex> indexes = client.loadIndexesForShow("default", "indexed", metrics);
            Assertions.assertEquals(1, indexes.size());
            Assertions.assertEquals("replacement_idx", indexes.get(0).getName());
            List<LancePhysicalIndexEntry> entries = client.loadIndexEntries("default", "indexed", metrics);
            Assertions.assertEquals(1, entries.size());
            Assertions.assertEquals("replacement_idx", entries.get(0).getName());
            cached = client.loadTableMetadata("default", "indexed", LanceRefSelector.latest(), metrics);
            Assertions.assertEquals(uri, cached.getAccess().getDatasetUri());
            Assertions.assertEquals(3, namespace.describes.size());
        }
    }

    @Test
    void restCatalogsRefuseBothBeforeReadingAnything() {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "lance");
        properties.put("lance.catalog.type", "rest");
        properties.put("lance.rest.uri", "http://127.0.0.1:1");
        LanceConnector rest = (LanceConnector) new LanceConnectorProvider().create(properties,
                new LanceTestContext());
        try {
            LanceTestSession session = new LanceTestSession();
            ConnectorMetadata metadata = rest.getMetadata(session);
            LanceTableHandle table = new LanceTableHandle("default", "all_types");
            DorisConnectorException show = Assertions.assertThrows(DorisConnectorException.class,
                    () -> ((ConnectorIndexOps) metadata).listIndexes(session, table));
            Assertions.assertEquals("SHOW INDEX is not supported for Lance REST catalogs", show.getMessage());
            DorisConnectorException entries = Assertions.assertThrows(DorisConnectorException.class,
                    () -> ((ConnectorMetadataTableOps) metadata).listMetadataTableRows(session,
                            "lance_index_entries", table, "default", "all_types", Collections.emptyMap()));
            Assertions.assertEquals("lance_index_entries is not supported for Lance REST catalogs",
                    entries.getMessage());
        } finally {
            rest.close();
        }
    }

    @Test
    void theProviderDeclaresIndexEntriesWithTheColumnsOfBranch42() {
        List<ConnectorMetadataTableFunction> functions = new LanceConnectorProvider().getMetadataTableFunctions();
        Assertions.assertEquals(1, functions.size());
        Assertions.assertEquals("lance_index_entries", functions.get(0).getName());
        Assertions.assertTrue(functions.get(0).getArguments().isEmpty());
        List<String> columns = new ArrayList<>();
        for (ConnectorColumn column : functions.get(0).getColumns()) {
            Assertions.assertFalse(column.isNullable(), column.getName());
            columns.add(column.getName() + " " + column.getType().getTypeName());
        }
        Assertions.assertEquals(Arrays.asList("CatalogName STRING", "DatabaseName STRING", "TableName STRING",
                "IndexName STRING", "IndexUuid STRING", "DatasetVersion BIGINT"), columns);
    }

    /** Commits three rows of {@code id}, {@code name} and {@code attributes{child.with.dot, plain}}. */
    private static void writeRows(String uri) {
        Field child = Field.nullable("child.with.dot", ArrowType.Utf8.INSTANCE);
        Field plain = Field.nullable("plain", new ArrowType.Int(32, true));
        Field attributes = new Field("attributes", FieldType.nullable(ArrowType.Struct.INSTANCE),
                Arrays.asList(child, plain));
        Schema schema = new Schema(Arrays.asList(Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("name", ArrowType.Utf8.INSTANCE), attributes));
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot rows = VectorSchemaRoot.create(schema, allocator)) {
            rows.allocateNew();
            IntVector ids = (IntVector) rows.getVector("id");
            VarCharVector names = (VarCharVector) rows.getVector("name");
            StructVector struct = (StructVector) rows.getVector("attributes");
            VarCharVector labels = struct.getChild("child.with.dot", VarCharVector.class);
            IntVector plains = struct.getChild("plain", IntVector.class);
            for (int i = 0; i < 3; i++) {
                ids.setSafe(i, i);
                names.setSafe(i, ("name" + i).getBytes(StandardCharsets.UTF_8));
                struct.setIndexDefined(i);
                labels.setSafe(i, ("label" + i).getBytes(StandardCharsets.UTF_8));
                plains.setSafe(i, i * 10);
            }
            rows.setRowCount(3);
            List<FragmentMetadata> fragments = Fragment.create(uri, allocator, rows, new WriteParams.Builder().build());
            new FragmentOperation.Overwrite(fragments, schema)
                    .commit(allocator, uri, Optional.empty(), Collections.emptyMap()).close();
        }
    }
}
