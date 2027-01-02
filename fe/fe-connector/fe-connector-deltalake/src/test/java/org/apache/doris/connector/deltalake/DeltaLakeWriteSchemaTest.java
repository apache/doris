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
import org.apache.doris.thrift.TDeltaLakeColumnStats;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeTableSink;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TFieldPtr;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.internal.util.ColumnMapping;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

class DeltaLakeWriteSchemaTest {
    private static final TDeltaLakeColumnMappingMode NONE = TDeltaLakeColumnMappingMode.NONE;
    private static final String SELECTED = "delta.dataSkippingStatsColumns";
    private static final String LIMIT = "delta.dataSkippingNumIndexedCols";
    private static final String PREFIX = "delta.dataSkippingStringPrefixLength";
    private static final ObjectMapper JSON = new ObjectMapper();

    private static TDeltaLakeTableSink configure(DeltaLakeWriteSchema schema) {
        TDeltaLakeTableSink sink = new TDeltaLakeTableSink();
        schema.configure(sink);
        return sink;
    }

    private static StructField mapped(String name, String physical, int id, DataType type) {
        return new StructField(name, type, true, FieldMetadata.builder().putLong("delta.columnMapping.id", id)
                .putString("delta.columnMapping.physicalName", physical).build());
    }

    @Test
    void writesAllScalarTypesWithPrecisionAndTimestampSemantics() {
        StructType logical = new StructType()
                .add("flag", BooleanType.BOOLEAN, false).add("b", ByteType.BYTE).add("s", ShortType.SHORT)
                .add("i", IntegerType.INTEGER).add("l", LongType.LONG).add("f", FloatType.FLOAT)
                .add("d", DoubleType.DOUBLE).add("a", new DecimalType(9, 2)).add("b2", new DecimalType(18, 4))
                .add("c", new DecimalType(38, 10)).add("txt", StringType.STRING).add("raw", BinaryType.BINARY)
                .add("day", DateType.DATE).add("instant", TimestampType.TIMESTAMP)
                .add("wall", TimestampNTZType.TIMESTAMP_NTZ).add("v", VariantType.VARIANT);
        List<TField> thrift = configure(new DeltaLakeWriteSchema(logical, NONE, List.of(), false, Map.of()))
                .getWriteSchema().getRootField().getFields().stream().map(TFieldPtr::getFieldPtr).toList();
        Assertions.assertEquals(logical.fieldNames(), thrift.stream().map(TField::getName).toList());
        Assertions.assertEquals(List.of(TPrimitiveType.BOOLEAN, TPrimitiveType.TINYINT, TPrimitiveType.SMALLINT,
                TPrimitiveType.INT, TPrimitiveType.BIGINT, TPrimitiveType.FLOAT, TPrimitiveType.DOUBLE,
                TPrimitiveType.DECIMAL32, TPrimitiveType.DECIMAL64, TPrimitiveType.DECIMAL128I, TPrimitiveType.STRING,
                TPrimitiveType.VARBINARY, TPrimitiveType.DATEV2, TPrimitiveType.TIMESTAMPTZ,
                TPrimitiveType.DATETIMEV2, TPrimitiveType.VARIANT),
                thrift.stream().map(f -> f.getType().getType()).toList());
        Assertions.assertFalse(thrift.get(0).isIsOptional());
        Assertions.assertTrue(thrift.get(15).isIsOptional());
        Assertions.assertFalse(thrift.get(15).isSetId());
        Assertions.assertEquals(38, thrift.get(9).getType().getPrecision());
        Assertions.assertEquals(10, thrift.get(9).getType().getScale());
        Assertions.assertTrue(thrift.get(13).isTimestampIsAdjustedToUtc());
        Assertions.assertTrue(thrift.get(14).isSetTimestampIsAdjustedToUtc());
        Assertions.assertFalse(thrift.get(14).isTimestampIsAdjustedToUtc());
    }

    @ParameterizedTest
    @EnumSource(value = TDeltaLakeColumnMappingMode.class, names = {"NAME", "ID"})
    void mappedStructsAndCollectionsCarryOnlyAssignedParquetIds(TDeltaLakeColumnMappingMode mode) {
        StructField leaf = mapped("old,leaf", "col-leaf", 6, VariantType.VARIANT);
        StructField array = mapped("A", "col-a", 2, new ArrayType(new StructType().add(leaf), true));
        StructField map = mapped("M", "col-m", 3, new MapType(StringType.STRING, IntegerType.INTEGER, false));
        map = map.withNewMetadata(FieldMetadata.builder().fromMetadata(map.getMetadata())
                .putFieldMetadata("delta.columnMapping.nested.ids", FieldMetadata.builder()
                        .putLong("col-m.key", 92).putLong("col-m.value", 93).build()).build());
        StructType logical = new StructType().add(mapped("part", "col-p", 1, StringType.STRING))
                .add(array).add(map);
        TDeltaLakeTableSink sink = configure(new DeltaLakeWriteSchema(logical, mode, List.of("part"), true, Map.of()));
        Assertions.assertEquals(mode, sink.getColumnMappingMode());
        Assertions.assertEquals(List.of(0), sink.getPartitionColumnIndices());
        Assertions.assertEquals(List.of("part"), sink.getPartitionColumnLogicalNames());
        Assertions.assertEquals(List.of("col-p"), sink.getPartitionColumnPhysicalNames());
        Assertions.assertTrue(sink.isMaterializePartitionColumns());
        var fields = sink.getWriteSchema().getRootField().getFields();
        TField a = fields.get(1).getFieldPtr();
        Assertions.assertEquals("col-a", a.getName());
        Assertions.assertEquals(2, a.getId());
        TField element = a.getNestedField().getArrayField().getItemField().getFieldPtr();
        Assertions.assertTrue(element.isSetId());
        Assertions.assertEquals(-1, element.getId());
        TField variant = element.getNestedField().getStructField().getFields().get(0).getFieldPtr();
        Assertions.assertEquals("col-leaf", variant.getName());
        Assertions.assertEquals(6, variant.getId());
        var mapNode = fields.get(2).getFieldPtr().getNestedField().getMapField();
        Assertions.assertEquals(92, mapNode.getKeyField().getFieldPtr().getId());
        Assertions.assertEquals(93, mapNode.getValueField().getFieldPtr().getId());
        Assertions.assertFalse(mapNode.getKeyField().getFieldPtr().isIsOptional());
        Assertions.assertFalse(mapNode.getValueField().getFieldPtr().isIsOptional());
    }

    @ParameterizedTest
    @EnumSource(value = TDeltaLakeColumnMappingMode.class, names = {"NAME", "ID"})
    void bindsKernelCreatedMappedCollectionsAndMaterializedPartitions(TDeltaLakeColumnMappingMode mode,
            @TempDir Path warehouse) throws Exception {
        StructType record = new StructType().add("x", IntegerType.INTEGER);
        StructType logical = new StructType().add("part", StringType.STRING)
                .add("arr", new ArrayType(record, true)).add("map", new MapType(StringType.STRING, record, true));
        String path = warehouse.resolve("table").toString();
        try (DeltaLakeFileIO io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            Engine engine = DefaultEngine.create(io);
            DeltaKernelCompat.createTable(engine, path, logical,
                    DataLayoutSpec.partitioned(List.of(new Column("part"))),
                    Map.of("delta.columnMapping.mode", mode == TDeltaLakeColumnMappingMode.ID ? "id" : "name",
                            "delta.feature.materializePartitionColumns", "supported"), null);
            Snapshot snapshot = TableManager.loadSnapshot(path).build(engine);
            var binding = DeltaLakeWriteSchema.from(snapshot);
            var sink = configure(binding);
            Assertions.assertTrue(binding.materializesPartitionColumns());
            List<TFieldPtr> fields = sink.getWriteSchema().getRootField().getFields();
            Assertions.assertEquals(List.of(fields.get(0).getFieldPtr().getName()),
                    sink.getPartitionColumnPhysicalNames());
            Assertions.assertTrue(sink.getStatsNullCountPaths().isEmpty());
            Assertions.assertTrue(sink.getStatsMinMaxPaths().isEmpty());
            var element = fields.get(1).getFieldPtr().getNestedField().getArrayField().getItemField().getFieldPtr();
            var map = fields.get(2).getFieldPtr().getNestedField().getMapField();
            for (TField pseudo : List.of(element, map.getKeyField().getFieldPtr(), map.getValueField().getFieldPtr())) {
                Assertions.assertTrue(pseudo.isSetId());
                Assertions.assertEquals(-1, pseudo.getId());
            }
            TField child = element.getNestedField().getStructField().getFields().get(0).getFieldPtr();
            Assertions.assertTrue(child.getId() > 0);
            Assertions.assertNotEquals("x", child.getName());
        }
    }

    @Test
    void omitsCollatedBoundsOnTheWireInReportsAndInStructuredCheckpoints() throws Exception {
        var lower = new StringType("SPARK.UTF8_LCASE");
        StructType logical = new StructType().add("normal", StringType.STRING).add("label", lower)
                .add("s", new StructType().add("nested", new StringType("ICU.DE_DE")));
        var schema = new DeltaLakeWriteSchema(logical, TDeltaLakeColumnMappingMode.NONE, List.of(), false, Map.of());
        var sink = configure(schema);
        Assertions.assertEquals(List.of("normal", "label", "s.nested"), sink.getStatsNullCountPaths());
        Assertions.assertEquals(List.of("normal"), sink.getStatsMinMaxPaths());
        var report = report(3, Map.of("normal", "a", "label", "z", "s.nested", "ß"),
                Map.of("normal", "b", "label", "A", "s.nested", "a"), Map.of("label", 1L, "s.nested", 2L));
        JsonNode stats = JSON.readTree(schema.statistics(report).serializeAsJson(logical));
        Assertions.assertEquals("a", stats.at("/minValues/normal").textValue());
        Assertions.assertEquals(1, stats.at("/nullCount/label").intValue());
        Assertions.assertEquals(2, stats.at("/nullCount/s/nested").intValue());
        Assertions.assertTrue(stats.at("/minValues/label").isMissingNode());
        Assertions.assertTrue(stats.at("/maxValues/s/nested").isMissingNode());
        StructType checkpoint = DeltaKernelCompat.checkpointStatsSchema(logical);
        for (String bound : List.of("minValues", "maxValues")) {
            Assertions.assertEquals(List.of("normal"), ((StructType) checkpoint.get(bound).getDataType()).fieldNames());
        }
    }

    @Test
    void parsesQuotedStatsIdentifiersAndMapsLogicalSelectionsToPhysicalLeaves() throws Exception {
        StructType nested = new StructType().add(mapped("d.ot", "leaf.with.dot", 3, IntegerType.INTEGER))
                .add(mapped("v`k", "col-v", 4, VariantType.VARIANT));
        StructType logical = new StructType().add(mapped("PART", "col-p", 1, StringType.STRING))
                .add(mapped("a,b", "col-s", 2, nested)).add(mapped("raw", "col-b", 5, BinaryType.BINARY));
        Map<String, String> props = Map.of(SELECTED, "`a,b` . `d.ot`, `a,b`.`v``k`, RAW, stale_name, part",
                LIMIT, "0", PREFIX, "4");
        DeltaLakeWriteSchema schema = new DeltaLakeWriteSchema(logical, TDeltaLakeColumnMappingMode.NAME,
                List.of("PART"), false, props);
        TDeltaLakeTableSink sink = configure(schema);
        Assertions.assertTrue(sink.isCollectColumnStats());
        Assertions.assertEquals(List.of("col-s.leaf.with.dot", "col-s.col-v", "col-b"), sink.getStatsNullCountPaths());
        Assertions.assertEquals(List.of("col-s.leaf.with.dot"), sink.getStatsMinMaxPaths());
        Assertions.assertEquals(4, sink.getStatsStringPrefixLength());
        var report = report(3, Map.of("col-s.leaf.with.dot", "2", "col-s.col-v", "misleading"),
                Map.of("col-s.leaf.with.dot", "8"), Map.of("col-s.col-v", 2L, "col-b", 1L));
        StructType physical = ColumnMapping.convertToPhysicalSchema(
                logical, logical, ColumnMapping.ColumnMappingMode.NAME);
        JsonNode stats = JSON.readTree(schema.statistics(report).serializeAsJson(physical));
        Assertions.assertEquals(2, stats.at("/minValues/col-s/leaf.with.dot").intValue());
        Assertions.assertEquals(8, stats.at("/maxValues/col-s/leaf.with.dot").intValue());
        Assertions.assertEquals(2, stats.at("/nullCount/col-s/col-v").intValue());
        Assertions.assertTrue(stats.at("/minValues/col-s/col-v").isMissingNode());
        Assertions.assertEquals(1, stats.at("/nullCount/col-b").intValue());
        Assertions.assertFalse(stats.get("minValues").has("a,b"));
        var materialized = configure(new DeltaLakeWriteSchema(logical, TDeltaLakeColumnMappingMode.ID, List.of("PART"),
                true, Map.of(SELECTED, "`a,b`,part")));
        Assertions.assertEquals(List.of("col-s.leaf.with.dot", "col-s.col-v"),
                materialized.getStatsNullCountPaths());
        Assertions.assertEquals(List.of("col-s.leaf.with.dot"), materialized.getStatsMinMaxPaths());
    }

    @ParameterizedTest
    @EnumSource(value = TDeltaLakeColumnMappingMode.class, names = {"NAME", "ID"})
    void materializedPartitionsDoNotConsumeTheIndexedColumnLimit(TDeltaLakeColumnMappingMode mode) {
        var schema = new StructType().add(mapped("p", "col-p", 1, StringType.STRING))
                .add(mapped("id", "col-id", 2, IntegerType.INTEGER))
                .add(mapped("other", "col-other", 3, IntegerType.INTEGER));
        var sink = configure(new DeltaLakeWriteSchema(schema, mode, List.of("p"), true, Map.of(LIMIT, "1")));
        Assertions.assertTrue(sink.isMaterializePartitionColumns());
        Assertions.assertEquals(List.of("col-p"), sink.getPartitionColumnPhysicalNames());
        Assertions.assertEquals(List.of("col-id"), sink.getStatsNullCountPaths());
        Assertions.assertEquals(List.of("col-id"), sink.getStatsMinMaxPaths());
    }

    @Test
    void appliesIndexedLeafLimitAndOmitsAmbiguousWireKeys() {
        StructType logical = new StructType().add("p", StringType.STRING)
                .add("array", new ArrayType(IntegerType.INTEGER, false)).add("v", VariantType.VARIANT)
                .add("s", new StructType().add("x", IntegerType.INTEGER).add("y", IntegerType.INTEGER));
        var two = configure(new DeltaLakeWriteSchema(logical, NONE, List.of("p"), false, Map.of(LIMIT, "2")));
        Assertions.assertEquals(List.of("v"), two.getStatsNullCountPaths());
        var all = configure(new DeltaLakeWriteSchema(logical, NONE, List.of("p"), false, Map.of(LIMIT, "-1")));
        Assertions.assertEquals(List.of("v", "s.x", "s.y"), all.getStatsNullCountPaths());
        Assertions.assertEquals(List.of("s.x", "s.y"), all.getStatsMinMaxPaths());
        var disabled = configure(new DeltaLakeWriteSchema(logical, NONE, List.of("p"), false, Map.of(LIMIT, "0")));
        Assertions.assertFalse(disabled.isCollectColumnStats());
        Assertions.assertTrue(disabled.getStatsNullCountPaths().isEmpty());
        var ambiguous = configure(new DeltaLakeWriteSchema(logical.add("s.x", StringType.STRING),
                NONE, List.of(), false, Map.of(SELECTED, "`s.x`,s.y")));
        Assertions.assertEquals(List.of("s.y"), ambiguous.getStatsMinMaxPaths());
        for (String invalid : List.of("s.", "s,,x", "`unclosed", "s..x", "s, ")) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> new DeltaLakeWriteSchema(logical, NONE, List.of(), false, Map.of(SELECTED, invalid)));
        }
    }

    @Test
    void serializesNestedTimestampBoundsWithoutPruningSubmillisecondRows() throws Exception {
        var pair = new StructType().add("tz", TimestampType.TIMESTAMP).add("ntz", TimestampNTZType.TIMESTAMP_NTZ);
        var logical = new StructType().add("old", pair).add("now", pair).add("exact", pair);
        var schema = new DeltaLakeWriteSchema(logical, NONE, List.of(), false, Map.of());
        Map<String, String> endpoints = Map.of("old.tz", "1969-12-31T23:59:59.123456Z",
                "old.ntz", "1969-12-31T23:59:59.123456", "now.tz", "2024-01-01T00:00:00.000001Z",
                "now.ntz", "2024-01-01T00:00:00.000001", "exact.tz", "2024-01-01T00:00:00.009000Z",
                "exact.ntz", "2024-01-01T00:00:00.009000");
        JsonNode json = JSON.readTree(schema.statistics(report(1, endpoints, endpoints, Map.of()))
                .serializeAsJson(logical));
        Assertions.assertEquals("1969-12-31T23:59:59.123Z", json.at("/minValues/old/tz").textValue());
        Assertions.assertEquals("1969-12-31T23:59:59.124Z", json.at("/maxValues/old/tz").textValue());
        Assertions.assertEquals("1969-12-31T23:59:59.124", json.at("/maxValues/old/ntz").textValue());
        Assertions.assertEquals("2024-01-01T00:00:00.001Z", json.at("/maxValues/now/tz").textValue());
        Assertions.assertEquals("2024-01-01T00:00:00.001", json.at("/maxValues/now/ntz").textValue());
        Assertions.assertEquals("2024-01-01T00:00:00.009", json.at("/maxValues/exact/ntz").textValue());
        Instant max = Instant.ofEpochSecond(Math.floorDiv(Long.MAX_VALUE, 1_000_000L),
                1000L * Math.floorMod(Long.MAX_VALUE, 1_000_000L));
        Assertions.assertTrue(schema.statistics(report(1, Map.of(), Map.of("old.tz", max.toString()), Map.of()))
                .getMaxValues().isEmpty());
    }

    @Test
    void keepsSignedZeroInfinityDecimalUtf8AndNullCountsAndSuppressesNan() throws Exception {
        var logical = new StructType().add("f", FloatType.FLOAT).add("d", DoubleType.DOUBLE)
                .add("n", DoubleType.DOUBLE).add("dec", new DecimalType(9, 2)).add("s", StringType.STRING)
                .add("day", DateType.DATE).add("flag", BooleanType.BOOLEAN).add("v", VariantType.VARIANT);
        var schema = new DeltaLakeWriteSchema(logical, NONE, List.of(), false, Map.of());
        var data = report(5, Map.of("f", "-0.0", "d", "-Infinity", "n", "1.0", "dec", "-12.34",
                        "s", "中😀", "day", "1969-12-31", "flag", "false", "v", "no bounds"),
                Map.of("f", "0.0", "d", "Infinity", "n", "NaN", "s", "中😁"),
                Map.of("v", 2L));
        String json = schema.statistics(data).serializeAsJson(logical);
        JsonNode stats = JSON.readTree(json);
        Assertions.assertEquals(5, stats.get("numRecords").longValue());
        Assertions.assertTrue(stats.get("tightBounds").booleanValue());
        Assertions.assertEquals("-Infinity", stats.at("/minValues/d").textValue());
        Assertions.assertEquals("Infinity", stats.at("/maxValues/d").textValue());
        Assertions.assertEquals("-0.0", stats.at("/minValues/f").asText());
        Assertions.assertEquals("0.0", stats.at("/maxValues/f").asText());
        Assertions.assertEquals(new BigDecimal("-12.34"), stats.at("/minValues/dec").decimalValue());
        Assertions.assertTrue(stats.at("/minValues/flag").isBoolean());
        Assertions.assertEquals("1969-12-31", stats.at("/minValues/day").textValue());
        Assertions.assertEquals("中😁", stats.at("/maxValues/s").textValue());
        Assertions.assertEquals(2, stats.at("/nullCount/v").intValue());
        Assertions.assertTrue(stats.at("/maxValues/n").isMissingNode());
        Assertions.assertTrue(stats.at("/minValues/n").isMissingNode());
        Assertions.assertTrue(stats.at("/minValues/v").isMissingNode());
        Assertions.assertEquals(Double.POSITIVE_INFINITY, DataFileStatistics.deserializeFromJson(json, logical)
                .orElseThrow().getMaxValues().get(new Column("d")).getValue());
    }

    @Test
    void partitionLiteralsUseLogicalNamesExactMicrosecondsAndTheReportedNullMask() {
        var logical = new StructType().add("P", StringType.STRING).add("raw", BinaryType.BINARY)
                .add("wall", TimestampNTZType.TIMESTAMP_NTZ).add("instant", TimestampType.TIMESTAMP)
                .add("flag", BooleanType.BOOLEAN, false);
        var schema = new DeltaLakeWriteSchema(logical, NONE, logical.fieldNames(), false, Map.of());
        var file = new TDeltaLakeCommitData();
        file.setPartitionValues(List.of("", "中", "1969-12-31 23:59:59.999999",
                "1970-01-01T00:00:00.000001Z", "true"));
        file.setPartitionNullMask(List.of(true, false, false, false, false));
        Map<String, Literal> values = schema.partitionValues(file);
        Assertions.assertEquals(Literal.ofNull(StringType.STRING), values.get("P"));
        Assertions.assertArrayEquals(new byte[] {(byte) 0xe4, (byte) 0xb8, (byte) 0xad},
                (byte[]) values.get("raw").getValue());
        Assertions.assertEquals(Literal.ofTimestampNtz(-1), values.get("wall"));
        Assertions.assertEquals(Literal.ofTimestamp(1), values.get("instant"));
        Assertions.assertEquals(Literal.ofBoolean(true), values.get("flag"));
        file.setPartitionNullMask(List.of(false, false, false, false, false));
        Assertions.assertNull(schema.partitionValues(file).get("P").getValue());
        file.setPartitionNullMask(List.of(true, false, false, false, true));
        Assertions.assertThrows(DorisConnectorException.class, () -> schema.partitionValues(file));
        file.setPartitionNullMask(List.of(true));
        Assertions.assertThrows(DorisConnectorException.class, () -> schema.partitionValues(file));
    }

    @ParameterizedTest
    @CsvSource({"string,false,true", "binary,false,true", "string,true,true", "binary,true,true",
            "string,false,false", "binary,false,false", "string,true,false", "binary,true,false"})
    void normalizesOnlyConsistentEmptyPartitionReports(String kind, boolean materialized, boolean nullable) {
        DataType type = "binary".equals(kind) ? BinaryType.BINARY : StringType.STRING;
        var schema = new DeltaLakeWriteSchema(new StructType().add("p", type, nullable), NONE,
                List.of("p"), materialized, Map.of());
        var file = new TDeltaLakeCommitData().setPartitionValues(List.of(""))
                .setPartitionNullMask(List.of(false));
        if (materialized || !nullable) {
            Assertions.assertThrows(DorisConnectorException.class, () -> schema.partitionValues(file));
        } else {
            Assertions.assertNull(schema.partitionValues(file).get("p").getValue());
        }
        file.setPartitionNullMask(List.of(true));
        if (nullable) {
            Assertions.assertNull(schema.partitionValues(file).get("p").getValue());
        } else {
            Assertions.assertThrows(DorisConnectorException.class, () -> schema.partitionValues(file));
        }
    }

    @Test
    void readsCanonicalStatisticsPropertiesWithoutCaseSensitivityAndRejectsAmbiguity() {
        StructType schema = new StructType().add("s", StringType.STRING);
        for (String key : List.of(PREFIX, PREFIX.toUpperCase(java.util.Locale.ROOT),
                PREFIX.toLowerCase(java.util.Locale.ROOT))) {
            var sink = configure(new DeltaLakeWriteSchema(schema, NONE, List.of(), false,
                    Map.of(key, "0", LIMIT.toLowerCase(java.util.Locale.ROOT), "0",
                            SELECTED.toUpperCase(java.util.Locale.ROOT), "s")));
            Assertions.assertEquals(0, sink.getStatsStringPrefixLength());
            Assertions.assertEquals(List.of("s"), sink.getStatsMinMaxPaths());
        }
        for (String key : List.of(PREFIX, LIMIT, SELECTED)) {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> new DeltaLakeWriteSchema(schema, NONE, List.of(), false,
                            Map.of(key, "1", key.toUpperCase(java.util.Locale.ROOT), "2")));
            Assertions.assertTrue(failure.getMessage().contains("Duplicate Delta statistics property"));
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> new DeltaLakeWriteSchema(
                schema, NONE, List.of(), false,
                Map.of(SELECTED, "s", LIMIT, "1", "DELTA.DATASKIPPINGNUMINDEXEDCOLS", "2")));
        for (String invalid : List.of("-1", "bad", "2147483648")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> new DeltaLakeWriteSchema(
                    schema, NONE, List.of(), false, Map.of(PREFIX, invalid)));
        }
        Assertions.assertEquals(32, configure(new DeltaLakeWriteSchema(schema, NONE, List.of(), false, Map.of()))
                .getStatsStringPrefixLength());
    }

    @Test
    void preservesAValidLowerBoundWhenThereIsNoSafeUpperBound() {
        var schema = new DeltaLakeWriteSchema(new StructType().add("s", StringType.STRING), NONE,
                List.of(), false, Map.of(PREFIX, "1"));
        String lower = new String(Character.toChars(Character.MAX_CODE_POINT));
        var stats = schema.statistics(report(1, Map.of("s", lower), Map.of(), Map.of("s", 0L)));
        Assertions.assertEquals(lower, stats.getMinValues().get(new Column("s")).getValue());
        Assertions.assertFalse(stats.getMaxValues().containsKey(new Column("s")));
    }

    private static TDeltaLakeCommitData report(long rows, Map<String, String> min, Map<String, String> max,
            Map<String, Long> nulls) {
        var result = new TDeltaLakeCommitData();
        result.setRowCount(rows);
        var stats = new TDeltaLakeColumnStats();
        stats.setMinValues(min);
        stats.setMaxValues(max);
        stats.setNullCounts(nulls);
        result.setColumnStats(stats);
        return result;
    }
}
