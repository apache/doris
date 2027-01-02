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

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DorisManifestsTable;
import org.apache.iceberg.DorisReadTableMetadata;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;

class DorisManifestsTableTest {
    @Test
    void retainedInlineManifestsNeedNeitherCountsNorAMetadataFile() throws Exception {
        try (InMemoryCatalog catalog = new InMemoryCatalog()) {
            catalog.initialize("fixture", Map.of("warehouse", "memory://warehouse"));
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "legacy"),
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(), Map.of("format-version", "1"));
            table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("memory:///data.parquet")
                    .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
            String manifest = table.currentSnapshot().allManifests(table.io()).get(0).path();
            String rooted = "/metadata/" + table.currentSnapshot().snapshotId() + ".avro";
            try (var input = table.io().newInputFile(manifest).newStream();
                    var output = table.io().newOutputFile(rooted).create()) {
                input.transferTo(output);
            }
            table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
            TableMetadata metadata = ((BaseTable) table).operations().current();
            // V1 stored only manifest paths. REST can supply this history without a metadata JSON location.
            ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(metadata));
            ObjectNode snapshot = (ObjectNode) json.get("snapshots").get(0);
            snapshot.remove("manifest-list");
            snapshot.putArray("manifests").add(rooted);
            for (String location : new String[] {metadata.metadataFileLocation(), null}) {
                TableMetadata parsed = TableMetadataParser.fromJson(location, json.toString());
                Table inline = new BaseTable(new StaticTableOperations(DorisReadTableMetadata.copy(parsed),
                        table.io()), table.name());
                Table view = IcebergSnapshotTableOperations.v4ReadTable(inline);
                if (location != null) {
                    // Snapshot serialization seeds the SDK's inline list with its dummy FileIO.
                    TableMetadataParser.toJson(((BaseTable) view).operations().current());
                } else {
                    // A preceding $all_delete_files can cache a V4 input for the same embedded V1 path.
                    try (var output = table.io().newOutputFile(table.location() + "/" + rooted).create()) {
                        output.write(1);
                    }
                    Assertions.assertTrue(view.snapshots().iterator().next()
                            .deleteManifests(view.io()).isEmpty());
                }
                AtomicBoolean cancelled = new AtomicBoolean();
                IcebergScanFileIO guard = new IcebergScanFileIO(view.io(), () -> {
                    if (cancelled.get()) {
                        throw new CancellationException();
                    }
                });
                TableScan scan = new DorisManifestsTable(view, IcebergScanFileIO.forInlineManifests(guard),
                        () -> { }).newScan();
                Assertions.assertEquals(List.of(List.of(rooted)), rows(scan.select("path")));
                Assertions.assertEquals(List.of(List.of(table.io().newInputFile(rooted).getLength())),
                        rows(scan.select("length")));
                Assertions.assertEquals(List.of(Arrays.asList(null, null, null)), rows(scan.select(
                        "added_data_files_count", "existing_data_files_count", "deleted_data_files_count")));
                Assertions.assertEquals(Arrays.asList(null, null, null, 0, 0, 0),
                        ((List<?>) rows(scan).get(0)).subList(5, 11));
                cancelled.set(true);
                Assertions.assertThrows(CancellationException.class, () -> rows(scan.select("length")));
            }
        }
    }

    @Test
    void projectedManifestRowsMatchSdkAcrossContentsAndPinnedSnapshots() throws Exception {
        try (InMemoryCatalog catalog = new InMemoryCatalog()) {
            catalog.initialize("fixture", Map.of());
            catalog.createNamespace(Namespace.of("db"));
            Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
            PartitionSpec spec = PartitionSpec.builderFor(schema).identity("id").build();
            Table table = catalog.createTable(TableIdentifier.of("db", "table"), schema, spec,
                    Map.of("format-version", "2"));
            DataFile removedData = DataFiles.builder(spec).withPath("memory:///removed-data.parquet")
                    .withPartitionPath("id=17").withFileSizeInBytes(100).withRecordCount(8).build();
            table.newFastAppend().appendFile(removedData).appendFile(DataFiles.builder(spec)
                    .withPath("memory:///data.parquet").withPartitionPath("id=17")
                    .withFileSizeInBytes(100).withRecordCount(8).build()).commit();
            long firstSnapshot = table.currentSnapshot().snapshotId();
            // V3 writers require DVs; legacy position-delete manifests remain readable after upgrade.
            DeleteFile removedDelete = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                    .withPath("memory:///removed-delete.parquet").withPartitionPath("id=17")
                    .withFileSizeInBytes(50).withRecordCount(2).build();
            table.newRowDelta().addDeletes(removedDelete).addDeletes(FileMetadata.deleteFileBuilder(spec)
                    .ofPositionDeletes()
                    .withPath("memory:///delete.parquet").withPartitionPath("id=17")
                    .withFileSizeInBytes(50).withRecordCount(2).build()).commit();
            long added = table.currentSnapshot().snapshotId();
            // Keep a live entry in each manifest so the SDK exposes both nonzero deletion counts.
            table.newDelete().deleteFile(removedData).commit();
            long removed = table.currentSnapshot().snapshotId();
            table.newRowDelta().removeDeletes(removedDelete).commit();
            table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();
            Table sdk = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.MANIFESTS);
            Table streaming = new DorisManifestsTable(table, table.io(), () -> { });
            Assertions.assertTrue(rows(sdk.newScan().useSnapshot(removed).select("deleted_data_files_count"))
                    .contains(List.of(1)));
            Assertions.assertTrue(rows(sdk.newScan().select("deleted_delete_files_count")).contains(List.of(1)));
            for (long snapshot : List.of(firstSnapshot, added, removed, table.currentSnapshot().snapshotId())) {
                Assertions.assertEquals(rows(sdk.newScan().useSnapshot(snapshot)),
                        rows(streaming.newScan().useSnapshot(snapshot)));
                Assertions.assertEquals(rows(sdk.newScan().useSnapshot(snapshot)
                                .select("path", "partition_summaries")),
                        rows(streaming.newScan().useSnapshot(snapshot)
                                .select("path", "partition_summaries")));
                // SDK StructProjection rejects partial list-element structs; preserve that contract.
                Assertions.assertThrows(IllegalArgumentException.class, () -> rows(sdk.newScan()
                        .useSnapshot(snapshot).select("path", "partition_summaries.lower_bound")));
                Assertions.assertThrows(IllegalArgumentException.class, () -> rows(streaming.newScan()
                        .useSnapshot(snapshot).select("path", "partition_summaries.lower_bound")));
            }
            Assertions.assertEquals(2, rows(streaming.newScan()).size());
            AtomicBoolean cancelled = new AtomicBoolean();
            Table cancellable = new DorisManifestsTable(table, table.io(), () -> {
                if (cancelled.get()) {
                    throw new CancellationException();
                }
            });
            try (CloseableIterable<FileScanTask> tasks = cancellable.newScan().planFiles();
                    CloseableIterable<StructLike> records = tasks.iterator().next().asDataTask().rows()) {
                StructLike row = records.iterator().next();
                cancelled.set(true);
                Assertions.assertThrows(CancellationException.class, () -> row.get(1, String.class));
            }
        }
    }

    private static List<Object> rows(TableScan scan) throws Exception {
        List<Object> result = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                try (CloseableIterable<StructLike> records = task.asDataTask().rows()) {
                    for (StructLike row : records) {
                        result.add(value(row, scan.schema().asStruct()));
                    }
                }
            }
        }
        return result;
    }

    private static Object value(Object source, Type type) {
        if (source == null) {
            return null;
        }
        if (type.isStructType()) {
            List<Object> values = new ArrayList<>();
            List<Types.NestedField> fields = type.asStructType().fields();
            for (int index = 0; index < fields.size(); index++) {
                values.add(value(((StructLike) source).get(index, Object.class), fields.get(index).type()));
            }
            return values;
        }
        if (type.isListType()) {
            List<Object> values = new ArrayList<>();
            for (Object element : (List<?>) source) {
                values.add(value(element, type.asListType().elementType()));
            }
            return values;
        }
        return source instanceof CharSequence ? source.toString() : source;
    }
}
