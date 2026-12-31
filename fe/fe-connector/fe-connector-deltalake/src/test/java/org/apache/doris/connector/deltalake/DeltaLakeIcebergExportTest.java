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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.internal.deletionvectors.Base85Codec;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.IOUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class DeltaLakeIcebergExportTest extends DeltaLakeWriteTestBase {
    private void createCompatible(boolean v3) {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        var props = v3 ? Map.of("delta.enableIcebergCompatV3", "true", "delta.enableDeletionVectors", "true",
                "delta.columnMapping.mode", "id")
                : Map.of("delta.enableIcebergCompatV2", "true", "delta.columnMapping.mode", "name");
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(), props, null);
    }

    private ObjectNode writeData(String name) throws Exception {
        var field = latest().getSchema().get("id").getMetadata();
        var id = field.getLong("delta.columnMapping.id");
        var metadata = FieldMetadata.builder().putLong("parquet.field.id", id).build();
        var schema = new StructType().add(field.getString("delta.columnMapping.physicalName"),
                IntegerType.INTEGER, true, metadata);
        var values = VectorUtils.buildColumnVector(List.of(17, 19), IntegerType.INTEGER);
        var batch = new DefaultColumnarBatch(2, schema, new ColumnVector[] {values});
        Path data = table.resolve(name);
        runtime.engine.getParquetHandler().writeParquetFileAtomically(data.toUri().toString(),
                Utils.singletonCloseableIterator(new FilteredColumnarBatch(batch, Optional.empty())));
        var add = JSON.createObjectNode().put("path", name).put("size", Files.size(data))
                .put("modificationTime", 2L).put("dataChange", true).put("stats", "{\"numRecords\":2}");
        add.putObject("partitionValues");
        return add;
    }

    @Test
    void preservesNonContiguousFileRowIdsCommitVersionsAndWatermark() throws Exception {
        createCompatible(true);
        var left = writeData("left.parquet").put("baseRowId", 15L).put("defaultRowCommitVersion", 1L);
        var right = writeData("right.parquet").put("baseRowId", 27L).put("defaultRowCommitVersion", 2L);
        log(1, Map.of("add", left), Map.of("domainMetadata", Map.of(
                "domain", "delta.rowTracking", "configuration", "{\"rowIdHighWaterMark\":16}", "removed", false)));
        log(2, Map.of("add", right), Map.of("domainMetadata", Map.of(
                "domain", "delta.rowTracking", "configuration", "{\"rowIdHighWaterMark\":34}", "removed", false)));
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        String path = DeltaLakeIcebergExport.execute(runtime, handle).getRows().get(0).get(2);
        var view = new HadoopTables(new Configuration()).load(path);
        Map<String, Long> ids = new HashMap<>();
        Map<String, Long> versions = new HashMap<>();
        try (var planned = view.newScan().planFiles()) {
            for (var task : planned) {
                var file = task.file();
                String name = new org.apache.hadoop.fs.Path(file.location()).getName();
                ids.put(name, file.firstRowId());
                versions.put(name, file.dataSequenceNumber());
            }
        }
        Assertions.assertEquals(Map.of("left.parquet", 15L, "right.parquet", 27L), ids);
        Assertions.assertEquals(Map.of("left.parquet", 1L, "right.parquet", 2L), versions);
        Assertions.assertEquals(35L, ((HasTableOperations) view).operations().current().nextRowId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void opensTheOriginalParquetThroughIcebergAndReconstructsDeletedPositions(boolean v3) throws Exception {
        createCompatible(v3);
        var id = latest().getSchema().get("id").getMetadata().getLong("delta.columnMapping.id");
        Path data = table.resolve("shared.parquet");
        var add = writeData("shared.parquet");
        if (v3) {
            // Delta's portable single-position deletion vector from the replay fixture. Position 0 is deleted.
            byte[] bitmap = HexFormat.of().parseHex(
                    "d1d339640100000000000000000000003a3000000100000000000000100000000000");
            add.put("baseRowId", 15L).put("defaultRowCommitVersion", 1L);
            add.putObject("deletionVector").put("storageType", "i").put("pathOrInlineDv", Base85Codec.encodeBytes(bitmap))
                    .put("sizeInBytes", bitmap.length).put("cardinality", 1);
            log(1, Map.of("add", add), Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                    "configuration", "{\"rowIdHighWaterMark\":16}", "removed", false)));
        } else {
            log(1, Map.of("add", add));
        }
        Snapshot pinned = latest();
        var handle = new DeltaLakeTableHandle("db", "t", pinned);
        byte[] original = Files.readAllBytes(data);
        var result = DeltaLakeIcebergExport.execute(runtime, handle).getRows().get(0);
        Assertions.assertEquals(List.of("1", "1"), result.subList(0, 2));
        var view = new HadoopTables(new Configuration()).load(result.get(2));
        Assertions.assertEquals(id.intValue(), view.schema().findField("id").fieldId());
        try (var planned = view.newScan().planFiles()) {
            var tasks = planned.iterator();
            var task = tasks.next();
            Assertions.assertFalse(tasks.hasNext());
            Assertions.assertEquals(data.toAbsolutePath().toString(), new org.apache.hadoop.fs.Path(
                    task.file().location()).toUri().getPath());
            Assertions.assertEquals(2L, task.file().recordCount());
            Assertions.assertEquals(v3 ? 1 : 0, task.deletes().size());
            if (v3) {
                Assertions.assertEquals(15L, task.file().firstRowId().longValue());
                Assertions.assertEquals(1L, task.file().dataSequenceNumber().longValue());
                var delete = task.deletes().get(0);
                Assertions.assertEquals(FileFormat.PUFFIN, delete.format());
                Assertions.assertEquals(task.file().location(), delete.referencedDataFile());
                byte[] bytes = new byte[Math.toIntExact(delete.contentSizeInBytes())];
                IOUtil.readFully(view.io().newInputFile(delete), delete.contentOffset(), bytes, 0, bytes.length);
                PositionDeleteIndex positions = PositionDeleteIndex.deserialize(bytes, delete);
                Assertions.assertTrue(positions.isDeleted(0));
                Assertions.assertFalse(positions.isDeleted(1));
            }
        }
        Assertions.assertArrayEquals(original, Files.readAllBytes(data));
        Assertions.assertEquals(1, latest().getVersion());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = {-1, 2})
    void rejectsMissingOrInvalidDefaultRowVersionsBeforePublishing(Long version) throws Exception {
        createCompatible(true);
        var add = writeData("invalid-version.parquet").put("baseRowId", 15L);
        if (version != null) {
            add.put("defaultRowCommitVersion", version);
        }
        log(1, Map.of("add", add), Map.of("domainMetadata", Map.of(
                "domain", "delta.rowTracking", "configuration", "{\"rowIdHighWaterMark\":16}", "removed", false)));
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        var failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeIcebergExport.execute(runtime, handle));
        Assertions.assertTrue(failure.getMessage().contains("row commit version"), failure::getMessage);
        try (var paths = Files.walk(table)) {
            Assertions.assertFalse(paths.anyMatch(path -> path.toString().endsWith(".metadata.json")));
        }
    }

    @Test
    void pinsExportVersionAndRefusesAnUnrelatedDataPath() throws Exception {
        createCompatible(false);
        var current = new DeltaLakeTableHandle("db", "t", latest());
        var result = DeltaLakeIcebergExport.execute(runtime, current).getRows().get(0);
        Assertions.assertEquals(List.of("0", "0"), result.subList(0, 2));
        var exported = new HadoopTables(new Configuration()).load(result.get(2));
        Assertions.assertNull(exported.currentSnapshot());
        log(1, Map.of("add", Map.of("path", "../other.parquet", "size", 30, "dataChange", true,
                "modificationTime", 2L, "partitionValues", Map.of(), "stats", "{\"numRecords\":1}")));
        var stale = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeIcebergExport.execute(runtime, current));
        Assertions.assertTrue(stale.getMessage().contains("changed before Iceberg export"));
        var changed = new DeltaLakeTableHandle("db", "t", latest());
        var invalid = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeIcebergExport.execute(runtime, changed));
        Assertions.assertTrue(invalid.getMessage().contains("relative Delta data paths"));
        try (var paths = Files.walk(table)) {
            Assertions.assertEquals(1, paths.filter(path -> path.toString().endsWith(".metadata.json")).count());
        }
    }

    @Test
    void preservesNestedCollectionIds() {
        createCompatible(false);
        var base = latest();
        DeltaKernelCompat.updateSchema(runtime.engine, location, DeltaKernelCompat.tableId(base),
                snapshot -> snapshot.getSchema().add("m", new MapType(StringType.STRING,
                        new ArrayType(IntegerType.INTEGER, false), true)));
        Snapshot updated = latest();
        var source = updated.getSchema().get("m").getMetadata();
        var ids = source.getMetadata("delta.columnMapping.nested.ids");
        String physical = source.getString("delta.columnMapping.physicalName");
        var map = new DeltaLakeIcebergSchema(updated).schema().findType("m").asMapType();
        Assertions.assertEquals(ids.getLong(physical + ".key").intValue(), map.keyId());
        Assertions.assertEquals(ids.getLong(physical + ".value").intValue(), map.valueId());
        Assertions.assertEquals(ids.getLong(physical + ".value.element").intValue(),
                map.valueType().asListType().elementId());
    }

    @Test
    void refusesMissingPhysicalIdsWithoutPublishingAMetadataFile() throws Exception {
        createCompatible(false);
        var report = data(name(QUERY, 1), List.of());
        log(1, Map.of("add", Map.of("path", name(QUERY, 1), "size", report.getFileSize(),
                "dataChange", true, "modificationTime", 2L, "partitionValues", Map.of(), "stats", "{\"numRecords\":1}")));
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeIcebergExport.execute(runtime, handle));
        try (var paths = Files.walk(table)) {
            Assertions.assertFalse(paths.anyMatch(path -> path.toString().endsWith(".metadata.json")));
        }
    }
}
