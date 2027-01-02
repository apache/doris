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
import org.apache.doris.thrift.TDeltaLakeTableSink;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.TableManager;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

class DeltaLakeIcebergCompatTest extends DeltaLakeWriteTestBase {
    @ParameterizedTest
    @CsvSource({
            "delta.enableIcebergCompatV2,icebergCompatV2,name,false",
            "delta.enableIcebergCompatV3,icebergCompatV3,name,true",
            "delta.enableIcebergWriterCompatV1,icebergCompatV2,id,false",
            "delta.enableIcebergWriterCompatV3,icebergCompatV3,id,true"
    })
    void materializesPartitionsAndAllCollectionIds(String property, String feature, String mode, boolean tracking) {
        var schema = DATA.add("items", new ArrayType(new MapType(StringType.STRING, IntegerType.INTEGER, true), true))
                .add("region", StringType.STRING);
        DeltaKernelCompat.createTable(runtime.engine, location, schema,
                DataLayoutSpec.partitioned(List.of(new Column("region"))),
                Map.of(property, "true", "delta.columnMapping.mode", mode), null);
        var snapshot = latest();
        DeltaKernelCompat.validateAppend(snapshot);
        Assertions.assertTrue(snapshot.getProtocol().getWriterFeatures().contains(feature));
        Assertions.assertEquals(tracking, DeltaKernelCompat.rowTrackingEnabled(snapshot));
        var sink = new TDeltaLakeTableSink();
        DeltaLakeWriteSchema binding = DeltaLakeWriteSchema.from(snapshot);
        binding.configure(sink);
        Assertions.assertTrue(sink.isMaterializePartitionColumns());
        var fields = sink.getWriteSchema().getRootField().getFields();
        Assertions.assertEquals(List.of(fields.get(2).getFieldPtr().getName()), sink.getPartitionColumnPhysicalNames());
        Assertions.assertEquals(List.of(fields.get(0).getFieldPtr().getName()), sink.getStatsNullCountPaths());
        Assertions.assertEquals(sink.getStatsNullCountPaths(), sink.getStatsMinMaxPaths());
        var item = fields.get(1).getFieldPtr().getNestedField().getArrayField().getItemField().getFieldPtr();
        var map = item.getNestedField().getMapField();
        var ids = new HashSet<Integer>();
        for (var field : fields) {
            Assertions.assertTrue(ids.add(field.getFieldPtr().getId()));
            if (property.contains("Writer")) {
                Assertions.assertEquals("col-" + field.getFieldPtr().getId(), field.getFieldPtr().getName());
            }
        }
        ids.add(item.getId());
        ids.add(map.getKeyField().getFieldPtr().getId());
        ids.add(map.getValueField().getFieldPtr().getId());
        Assertions.assertEquals(6, ids.size());
        Assertions.assertTrue(ids.stream().allMatch(id -> id > 0));
        if (tracking) {
            DeltaKernelCompat.configureRowTracking(snapshot, sink);
            DeltaLakeSchemaBuilder.appendTrackingFields(snapshot, sink);
            var tracked = sink.getWriteSchema().getRootField().getFields();
            Assertions.assertEquals(2147483540, tracked.get(3).getFieldPtr().getId());
            Assertions.assertEquals(2147483539, tracked.get(4).getFieldPtr().getId());
            Assertions.assertEquals(3, fields.size());
        }
    }

    @Test
    void failsBeforePublishingIncompatibleProtocols() {
        for (var options : List.of(Map.of("delta.enableIcebergCompatV2", "true", "delta.enableDeletionVectors", "true"),
                Map.of("delta.enableIcebergWriterCompatV1", "true", "delta.enableChangeDataFeed", "true"),
                Map.of("delta.enableIcebergCompatV3", "true", "delta.enableRowTracking", "false"),
                Map.of("delta.enableIcebergWriterCompatV3", "true", "delta.columnMapping.mode", "name"))) {
            Assertions.assertThrows(RuntimeException.class, () -> DeltaKernelCompat.createTable(runtime.engine,
                    location, DATA, DataLayoutSpec.noDataLayout(), options, null));
            Assertions.assertFalse(Files.exists(version(0)));
        }
    }

    @Test
    void rejectsMissingAndConflictingNestedIds() {
        for (long id : List.of(-1L, 0L, 1L, 8L)) {
            var nested = FieldMetadata.builder().putLong("col-1.element", id).build();
            var metadata = FieldMetadata.builder().putString("delta.columnMapping.physicalName", "col-1")
                    .putLong("delta.columnMapping.id", 1L).putFieldMetadata("delta.columnMapping.nested.ids", nested)
                    .build();
            StructType schema = new StructType().add("items", new ArrayType(IntegerType.INTEGER, true), true, metadata);
            Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeIcebergCompat.validateMapping(
                    schema, Map.of("delta.columnMapping.maxColumnId", "2")));
        }
    }

    @Test
    void propertyChangeAloneCannotUpgradeOldDataFiles() {
        var base = create();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.updateProperties(runtime.engine, location, DeltaKernelCompat.tableId(base),
                        Map.of("delta.enableIcebergCompatV2", "true")));
        Assertions.assertEquals(0, latest().getVersion());
    }

    @Test
    void evolvesNestedColumnsAndBlocksCompatToggleOnConstrainedTables() throws Exception {
        var defaults = FieldMetadata.builder().putString(DeltaLakeColumnDefaults.KEY, "7").build();
        var generated = FieldMetadata.builder().putString(DeltaLakeWriteRules.GENERATION, "id + 1").build();
        var initial = new StructType().add("id", IntegerType.INTEGER, false)
                .add("next_id", IntegerType.INTEGER);
        DeltaKernelCompat.createTable(runtime.engine, location,
                TableManager.buildCreateTableTransaction(location, initial, "test"),
                DataLayoutSpec.noDataLayout(),
                Map.of("delta.columnMapping.mode", "name",
                        "delta.enableIcebergCompatV3", "true",
                        DeltaLakeColumnDefaults.PROPERTY, "supported"),
                null, DeltaLakeCatalogType.FILESYSTEM,
                DeltaKernelCompat.filesystemCommitSource(location),
                Map.of("id", defaults, "next_id", generated));
        // Only a remote writer can add CHECK. Preserve the mapping and tracking metadata it sees.
        var protocol = (ObjectNode) actions(0, "protocol").get(0);
        var metadata = (ObjectNode) actions(0, "metaData").get(0);
        protocol.withArray("writerFeatures").add("checkConstraints");
        ((ObjectNode) metadata.get("configuration")).put("delta.constraints.positive_id", "id > 0");
        log(1, Map.of("protocol", protocol), Map.of("metaData", metadata));
        var constrained = latest();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.updateProperties(runtime.engine, location,
                        DeltaKernelCompat.tableId(constrained),
                        Map.of("delta.enableIcebergCompatV3", "false")));
        DeltaKernelCompat.updateSchema(runtime.engine, location, DeltaKernelCompat.tableId(constrained),
                snap -> snap.getSchema().add("tags", new ArrayType(StringType.STRING, true)));
        var evolved = latest();
        DeltaKernelCompat.validateAppend(evolved);
        var tags = evolved.getSchema().get("tags");
        Assertions.assertTrue(tags.getMetadata().contains(DeltaLakeIcebergCompat.NESTED));
        Assertions.assertEquals("7", evolved.getSchema().get("id").getMetadata().getString(DeltaLakeColumnDefaults.KEY));
        Assertions.assertEquals("id + 1",
                evolved.getSchema().get("next_id").getMetadata().getString(DeltaLakeWriteRules.GENERATION));
        Assertions.assertEquals("id > 0", evolved.getTableProperties().get("delta.constraints.positive_id"));
    }
}
