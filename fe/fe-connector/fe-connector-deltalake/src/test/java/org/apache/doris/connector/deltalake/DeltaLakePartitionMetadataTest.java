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
import org.apache.doris.thrift.TDeltaLakeColumnMappingMode;
import org.apache.doris.thrift.TDeltaLakeTableSink;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

class DeltaLakePartitionMetadataTest extends DeltaLakeWriteTestBase {
    private Snapshot snapshot(List<String> declared, TDeltaLakeColumnMappingMode mode) throws Exception {
        table = warehouse.resolve("db/t");
        StructField partition = new StructField("DT", StringType.STRING, true,
                FieldMetadata.builder().putLong("delta.columnMapping.id", 2)
                        .putString("delta.columnMapping.physicalName", "physical-partition").build());
        StructField id = new StructField("id", IntegerType.INTEGER, true,
                FieldMetadata.builder().putLong("delta.columnMapping.id", 1)
                        .putString("delta.columnMapping.physicalName", "physical-id").build());
        Map<String, Object> protocol = mode == TDeltaLakeColumnMappingMode.NONE
                ? Map.of("minReaderVersion", 1, "minWriterVersion", 2)
                : Map.of("minReaderVersion", 3, "minWriterVersion", 7,
                        "readerFeatures", List.of("columnMapping"), "writerFeatures", List.of("columnMapping"));
        Map<String, String> properties = mode == TDeltaLakeColumnMappingMode.NONE ? Map.of()
                : Map.of("delta.columnMapping.mode", mode.name().toLowerCase(java.util.Locale.ROOT));
        DeltaLakeTestTables.commit(table, 0, "partition-metadata", new StructType().add(id).add(partition),
                declared, protocol, properties, null, null);
        return TableManager.loadSnapshot(table.toString()).build(runtime.engine);
    }

    private void assertRejectedAtEveryBoundary(Snapshot snapshot, String queryColumn, String diagnostic,
            String expectedName) throws Exception {
        List<org.junit.jupiter.api.function.Executable> operations = List.of(
                () -> DeltaLakePartitionValues.normalize(snapshot, Map.of("DT", "x"), ZoneOffset.UTC),
                () -> DeltaLakeWriteSchema.from(snapshot),
                () -> new DeltaLakeOverwrite(DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of(), ZoneOffset.UTC)
                        .targets(snapshot, List.of()),
                () -> new DeltaLakeOverwrite(DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("DT", "x"),
                        ZoneOffset.UTC).targets(snapshot, List.of()),
                () -> DeltaLakeWritePlanProvider.partitionColumn(snapshot, queryColumn),
                () -> DeltaLakeGlueTableMetadata.create("t", table.toString(), null, Map.of(), snapshot),
                () -> DeltaLakeCdfRange.Layout.of(snapshot, snapshot),
                () -> DeltaLakeCdfRange.Layout.fromRemoveKeys(snapshot, java.util.Set.of("DT")),
                () -> DeltaLakeFeatureCheck.check(snapshot, false));
        for (var operation : operations) {
            var failure = Assertions.assertThrows(DorisConnectorException.class, operation);
            Assertions.assertTrue(failure.getMessage().contains(diagnostic), failure::getMessage);
            Assertions.assertTrue(failure.getMessage().contains(expectedName), failure::getMessage);
        }
        try (var connector = new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext()); var metadata = connector.getMetadata(null)) {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.getTableHandle(null, "db", "t"));
            Assertions.assertTrue(failure.getMessage().contains(diagnostic), failure::getMessage);
        }
    }

    @ParameterizedTest
    @CsvSource({"dt,NONE,in case", "missing,NONE,is missing", "dt,NAME,in case",
            "missing,NAME,is missing", "dt,ID,in case", "missing,ID,is missing"})
    void rejectsMalformedDeclarationsAtEveryPartitionBoundary(String declared,
            TDeltaLakeColumnMappingMode mode, String diagnostic) throws Exception {
        Snapshot snapshot = snapshot(List.of(declared), mode);
        assertRejectedAtEveryBoundary(snapshot, declared.toUpperCase(java.util.Locale.ROOT), diagnostic, declared);
    }

    @ParameterizedTest
    @EnumSource(TDeltaLakeColumnMappingMode.class)
    void rejectsDuplicateDeclarationsAtEveryPartitionBoundary(TDeltaLakeColumnMappingMode mode) throws Exception {
        Snapshot snapshot = snapshot(List.of("DT", "DT"), mode);
        assertRejectedAtEveryBoundary(snapshot, "dt", "Duplicate Delta partition column", "DT");
    }

    @ParameterizedTest
    @EnumSource(TDeltaLakeColumnMappingMode.class)
    void validDeclarationsRetainSqlCaseInsensitiveMatchingAndExcludePartitionStats(TDeltaLakeColumnMappingMode mode)
            throws Exception {
        Snapshot snapshot = snapshot(List.of("DT"), mode);
        Assertions.assertEquals("DT", DeltaLakeWritePlanProvider.partitionColumn(snapshot, "dt").getName());
        TDeltaLakeTableSink sink = new TDeltaLakeTableSink();
        DeltaLakeWriteSchema.from(snapshot).configure(sink);
        Assertions.assertEquals(List.of(1), sink.getPartitionColumnIndices());
        Assertions.assertEquals(List.of("DT"), sink.getPartitionColumnLogicalNames());
        Assertions.assertEquals(List.of(mode == TDeltaLakeColumnMappingMode.NONE ? "id" : "physical-id"),
                sink.getStatsNullCountPaths());
    }
}
