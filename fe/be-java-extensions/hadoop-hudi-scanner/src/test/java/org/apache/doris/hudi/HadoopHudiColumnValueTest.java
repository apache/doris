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

package org.apache.doris.hudi;

import org.apache.doris.jni.spi.utils.OffHeap;
import org.apache.doris.jni.spi.vec.ColumnType;
import org.apache.doris.jni.spi.vec.VectorColumn;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.common.type.Timestamp;
import org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.hadoop.hive.serde2.io.TimestampWritableV2;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.StructField;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.io.ArrayWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant.State;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.InstantGenerator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.hadoop.HoodieColumnProjectionUtils;
import org.apache.hudi.hadoop.HoodieParquetInputFormat;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public class HadoopHudiColumnValueTest {
    @Test
    public void testInstantCarriersAcrossTimezonesAndPrecisions() {
        java.util.TimeZone original = java.util.TimeZone.getDefault();
        try {
            for (String zone : new String[] {"UTC", "Asia/Shanghai", "America/New_York"}) {
                java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone(zone));
                for (int precision : new int[] {3, 6}) {
                    for (long epoch : new long[] {-1, 0, 1636263000123L, 1636266600123L}) {
                        if (precision == 6 && epoch > 0) {
                            epoch = epoch * 1000 + 456;
                        }
                        long units = precision == 3 ? 1000L : 1_000_000L;
                        java.time.Instant instant = java.time.Instant.ofEpochSecond(Math.floorDiv(epoch, units),
                                Math.floorMod(epoch, units) * (1_000_000_000L / units));
                        LocalDateTime expected = LocalDateTime.ofInstant(instant, java.time.ZoneOffset.UTC);
                        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneId.of(zone));
                        value.setField(ColumnType.parseType("ts", "timestamptz(" + precision + ")"),
                                PrimitiveObjectInspectorFactory.writableTimestampObjectInspector);
                        value.setRow(new LongWritable(epoch));
                        Assertions.assertEquals(expected, value.getTimeStampTz());
                        value.setRow(java.sql.Timestamp.from(instant));
                        Assertions.assertEquals(expected, value.getTimeStampTz());
                        value.setRow(new TimestampWritableV2(Timestamp.ofEpochSecond(
                                instant.getEpochSecond(), instant.getNano())));
                        Assertions.assertEquals(expected, value.getTimeStampTz());
                        value.setRow(null);
                        Assertions.assertTrue(value.isNull());
                    }
                }
            }
        } finally {
            java.util.TimeZone.setDefault(original);
        }
    }

    @Test
    public void testInstantTimestampUsesUtcComponents() {
        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneId.of("Asia/Shanghai"));
        value.setField(ColumnType.parseType("ts", "timestamptz(6)"), null);
        value.setRow(new LongWritable(-1));
        Assertions.assertEquals(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999000), value.getTimeStampTz());
        value.setField(ColumnType.parseType("ts", "timestamptz(6)"),
                PrimitiveObjectInspectorFactory.writableTimestampObjectInspector);
        value.setRow(new TimestampWritableV2(Timestamp.ofEpochSecond(1, 111333000)));
        Assertions.assertEquals(LocalDateTime.of(1970, 1, 1, 0, 0, 1, 111333000), value.getTimeStampTz());
    }

    @Test
    public void testInt64LocalTimestampIgnoresSessionTimezone() {
        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneId.of("America/Los_Angeles"));
        value.setField(ColumnType.parseType("ts", "datetimev2(6)"), null);
        value.setRow(new LongWritable(0));

        Assertions.assertEquals(LocalDateTime.of(1970, 1, 1, 0, 0), value.getDateTime());
    }

    @Test
    public void testInt96LocalTimestampIgnoresSessionTimezone() {
        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneId.of("America/Los_Angeles"));
        value.setField(ColumnType.parseType("ts", "datetimev2(6)"),
                PrimitiveObjectInspectorFactory.writableTimestampObjectInspector);
        value.setRow(new TimestampWritableV2(Timestamp.ofEpochSecond(0)));

        Assertions.assertEquals(LocalDateTime.of(1970, 1, 1, 0, 0), value.getDateTime());
    }

    @Test
    public void testJniUtcYearBounds() {
        org.apache.doris.jni.spi.utils.OffHeap.setTesting();
        org.apache.doris.jni.spi.vec.ColumnType columnType =
                org.apache.doris.jni.spi.vec.ColumnType.parseType("ts", "timestamptz(6)");
        for (String text : new String[] {"0000-12-31T23:59:59Z", "+10000-01-01T00:00:00Z"}) {
            java.time.Instant instant = java.time.Instant.parse(text);
            HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneId.of("America/Los_Angeles"));
            value.setField(columnType, PrimitiveObjectInspectorFactory.writableTimestampObjectInspector);
            value.setRow(new LongWritable(instant.getEpochSecond() * 1_000_000L));
            org.apache.doris.jni.spi.vec.VectorColumn column =
                    org.apache.doris.jni.spi.vec.VectorColumn.createWritableColumn(columnType, 1);
            try {
                // Doris accepts year zero; only the UTC instant outside years 0..9999 is invalid.
                if (text.startsWith("0000")) {
                    column.appendValue(value);
                    Assertions.assertEquals(java.time.LocalDateTime.ofInstant(instant, java.time.ZoneOffset.UTC),
                            column.getTimeStampTzColumn(0, 1)[0]);
                } else {
                    Assertions.assertThrows(IllegalArgumentException.class, () -> column.appendValue(value));
                }
            } finally {
                column.close();
            }
        }
    }

    @Test
    public void testGetDecimalWithLongWritableCarriers() {
        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC);
        ColumnType decimal64Scale2 = new ColumnType("col", ColumnType.Type.DECIMAL64, 18, 2);
        value.setField(decimal64Scale2,
                PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(new DecimalTypeInfo(18, 2)));

        value.setRow(new LongWritable(1234567L));
        Assertions.assertEquals(new BigDecimal("12345.67"), value.getDecimal());

        value.setRow(new LongWritable(0L));
        Assertions.assertEquals(new BigDecimal("0.00"), value.getDecimal());

        value.setRow(new LongWritable(-250L));
        Assertions.assertEquals(new BigDecimal("-2.50"), value.getDecimal());

        value.setRow(new LongWritable(999999999999999999L));
        Assertions.assertEquals(new BigDecimal("9999999999999999.99"), value.getDecimal());

        value.setRow(new LongWritable(-999999999999999999L));
        Assertions.assertEquals(new BigDecimal("-9999999999999999.99"), value.getDecimal());

        value.setRow(null);
        Assertions.assertTrue(value.isNull());

        ColumnType decimal64Scale0 = new ColumnType("col", ColumnType.Type.DECIMAL64, 18, 0);
        value.setField(decimal64Scale0,
                PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(new DecimalTypeInfo(18, 0)));
        value.setRow(new LongWritable(42L));
        Assertions.assertEquals(new BigDecimal("42"), value.getDecimal());
    }

    @Test
    public void testGetDecimalWithIntWritableCarriers() {
        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC);
        ColumnType decimal32Scale2 = new ColumnType("col", ColumnType.Type.DECIMAL32, 9, 2);
        value.setField(decimal32Scale2,
                PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(new DecimalTypeInfo(9, 2)));

        value.setRow(new IntWritable(12345));
        Assertions.assertEquals(new BigDecimal("123.45"), value.getDecimal());

        value.setRow(new IntWritable(0));
        Assertions.assertEquals(new BigDecimal("0.00"), value.getDecimal());

        value.setRow(new IntWritable(-12345));
        Assertions.assertEquals(new BigDecimal("-123.45"), value.getDecimal());

        value.setRow(new IntWritable(999999999));
        Assertions.assertEquals(new BigDecimal("9999999.99"), value.getDecimal());

        value.setRow(new IntWritable(-999999999));
        Assertions.assertEquals(new BigDecimal("-9999999.99"), value.getDecimal());

        value.setRow(null);
        Assertions.assertTrue(value.isNull());

        ColumnType decimal32Scale0 = new ColumnType("col", ColumnType.Type.DECIMAL32, 9, 0);
        value.setField(decimal32Scale0,
                PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(new DecimalTypeInfo(9, 0)));
        value.setRow(new IntWritable(42));
        Assertions.assertEquals(new BigDecimal("42"), value.getDecimal());
    }

    @Test
    public void testGetDecimalWithHiveDecimalCarriers() {
        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC);
        BigDecimal expected = new BigDecimal("456.789");
        HiveDecimal hiveDecimal = HiveDecimal.create(expected);

        value.setField(new ColumnType("col", ColumnType.Type.DECIMAL128, 20, 3),
                PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(new DecimalTypeInfo(20, 3)));
        value.setRow(new HiveDecimalWritable(hiveDecimal));
        Assertions.assertEquals(expected, value.getDecimal());

        value.setField(new ColumnType("col", ColumnType.Type.DECIMAL128, 20, 3),
                PrimitiveObjectInspectorFactory.javaHiveDecimalObjectInspector);
        value.setRow(hiveDecimal);
        Assertions.assertEquals(expected, value.getDecimal());

        value.setRow(null);
        Assertions.assertTrue(value.isNull());
    }

    @Test
    public void testNestedIntAndLongDecimalCarriers() {
        OffHeap.setTesting();
        ObjectInspector decimal32Oi =
                PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(new DecimalTypeInfo(9, 2));
        ObjectInspector decimal64Oi =
                PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(new DecimalTypeInfo(18, 2));

        ColumnType arrayType = ColumnType.parseType("arr", "array<decimal(9,2)>");
        ObjectInspector arrayOi = ObjectInspectorFactory.getStandardListObjectInspector(decimal32Oi);
        HadoopHudiColumnValue arrayValue = new HadoopHudiColumnValue(ZoneOffset.UTC);
        arrayValue.setField(arrayType, arrayOi);
        arrayValue.setRow(Arrays.asList(new IntWritable(12345), null, new IntWritable(-250)));
        VectorColumn arrayCol = VectorColumn.createWritableColumn(arrayType, 1);
        try {
            arrayCol.appendValue(arrayValue);
            Assertions.assertEquals(
                    Arrays.asList(new BigDecimal("123.45"), null, new BigDecimal("-2.50")),
                    arrayCol.getArrayColumn(0, 1)[0]);
        } finally {
            arrayCol.close();
        }

        ColumnType mapType = ColumnType.parseType("m", "map<string,decimal(18,2)>");
        ObjectInspector mapOi = ObjectInspectorFactory.getStandardMapObjectInspector(
                PrimitiveObjectInspectorFactory.javaStringObjectInspector, decimal64Oi);
        Map<String, Object> mapData = new LinkedHashMap<>();
        mapData.put("pos", new LongWritable(1234567L));
        mapData.put("nil", null);
        mapData.put("neg", new LongWritable(-250L));
        HadoopHudiColumnValue mapValue = new HadoopHudiColumnValue(ZoneOffset.UTC);
        mapValue.setField(mapType, mapOi);
        mapValue.setRow(mapData);
        VectorColumn mapCol = VectorColumn.createWritableColumn(mapType, 1);
        try {
            mapCol.appendValue(mapValue);
            Map<?, ?> restored = mapCol.getMapColumn(0, 1)[0];
            Assertions.assertEquals(new BigDecimal("12345.67"), restored.get("pos"));
            Assertions.assertNull(restored.get("nil"));
            Assertions.assertTrue(restored.containsKey("nil"));
            Assertions.assertEquals(new BigDecimal("-2.50"), restored.get("neg"));
        } finally {
            mapCol.close();
        }

        ColumnType structType = ColumnType.parseType("s", "struct<d32:decimal(9,2),d64:decimal(18,2),nil:decimal(9,2)>");
        ObjectInspector structOi = ObjectInspectorFactory.getStandardStructObjectInspector(
                Arrays.asList("d32", "d64", "nil"), Arrays.asList(decimal32Oi, decimal64Oi, decimal32Oi));
        HadoopHudiColumnValue structValue = new HadoopHudiColumnValue(ZoneOffset.UTC);
        structValue.setField(structType, structOi);
        structValue.setRow(Arrays.asList(new IntWritable(12345), new LongWritable(-999999999999999999L), null));
        VectorColumn structCol = VectorColumn.createWritableColumn(structType, 1);
        try {
            structCol.appendValue(structValue);
            Map<?, ?> restored = structCol.getStructColumn(0, 1)[0];
            Assertions.assertEquals(new BigDecimal("123.45"), restored.get("d32"));
            Assertions.assertEquals(new BigDecimal("-9999999999999999.99"), restored.get("d64"));
            Assertions.assertTrue(restored.containsKey("nil"));
            Assertions.assertNull(restored.get("nil"));
        } finally {
            structCol.close();
        }
    }

    @Test
    public void testParquetInt32AndInt64DecimalThroughHudiParquetInputFormat(@TempDir Path directory) throws Exception {
        OffHeap.setTesting();
        String instant = "20260101000000000";
        String fileId = "00000000-0000-0000-0000-000000000001";
        Configuration writeConf = new Configuration(false);
        writeConf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        HoodieTableMetaClient metaClient = HoodieTableMetaClient.newTableBuilder()
                .setTableType(HoodieTableType.COPY_ON_WRITE)
                .setTableName("t")
                .initTable(new HadoopStorageConfiguration(writeConf), directory.toString());

        MessageType parquetSchema = Types.buildMessage()
                .required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType()).named("_hoodie_commit_time")
                .required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType()).named("_hoodie_commit_seqno")
                .required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType()).named("_hoodie_record_key")
                .required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType()).named("_hoodie_partition_path")
                .required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType()).named("_hoodie_file_name")
                .optional(PrimitiveType.PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.decimalType(2, 9)).named("d32")
                .optional(PrimitiveType.PrimitiveTypeName.INT64)
                .as(LogicalTypeAnnotation.decimalType(2, 18)).named("d64")
                .optional(PrimitiveType.PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.decimalType(0, 9)).named("d0")
                .optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.decimalType(2, 10)).named("dbin")
                .optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16)
                .as(LogicalTypeAnnotation.decimalType(2, 20)).named("d128")
                .optional(PrimitiveType.PrimitiveTypeName.INT64)
                .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS)).named("ts")
                .named("decimal_record");

        String fileName = FSUtils.makeBaseFileName(instant, "0-0-0", fileId, ".parquet");
        Path file = directory.resolve(fileName);
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.toUri());
        SimpleGroupFactory factory = new SimpleGroupFactory(parquetSchema);
        BigDecimal[] expectedD32 = new BigDecimal[] {
                new BigDecimal("123.45"), new BigDecimal("-123.45"), new BigDecimal("0.00"), null};
        BigDecimal[] expectedD64 = new BigDecimal[] {
                new BigDecimal("1234567890123.45"), new BigDecimal("-2.50"), new BigDecimal("0.00"), null};
        BigDecimal[] expectedD0 = new BigDecimal[] {
                new BigDecimal("42"), new BigDecimal("-7"), new BigDecimal("0"), null};
        BigDecimal[] expectedDBin = new BigDecimal[] {
                new BigDecimal("12345678.90"), new BigDecimal("-99.01"), new BigDecimal("0.00"), null};
        BigDecimal[] expectedD128 = new BigDecimal[] {
                new BigDecimal("987654321098765432.10"),
                new BigDecimal("-123456789012345678.90"),
                new BigDecimal("0.00"),
                null};
        Long[] timestamps = new Long[] {1700000000000000L, 0L, 0L, null};
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(hadoopPath)
                .withType(parquetSchema).withConf(writeConf).build()) {
            for (int i = 0; i < expectedD32.length; i++) {
                Group group = factory.newGroup();
                group.add("_hoodie_commit_time", instant);
                group.add("_hoodie_commit_seqno", instant + "_0_" + i);
                group.add("_hoodie_record_key", String.valueOf(i));
                group.add("_hoodie_partition_path", "");
                group.add("_hoodie_file_name", fileName);
                if (expectedD32[i] != null) {
                    group.add("d32", expectedD32[i].unscaledValue().intValueExact());
                    group.add("d64", expectedD64[i].unscaledValue().longValueExact());
                    group.add("d0", expectedD0[i].unscaledValue().intValueExact());
                    group.add("dbin", Binary.fromConstantByteArray(expectedDBin[i].unscaledValue().toByteArray()));
                    group.add("d128", Binary.fromConstantByteArray(toFixedBytes(expectedD128[i], 16)));
                    group.add("ts", timestamps[i]);
                }
                writer.write(group);
            }
        }

        String avroSchema = "{\"type\":\"record\",\"name\":\"t\",\"fields\":["
                + "{\"name\":\"_hoodie_commit_time\",\"type\":\"string\"},"
                + "{\"name\":\"_hoodie_commit_seqno\",\"type\":\"string\"},"
                + "{\"name\":\"_hoodie_record_key\",\"type\":\"string\"},"
                + "{\"name\":\"_hoodie_partition_path\",\"type\":\"string\"},"
                + "{\"name\":\"_hoodie_file_name\",\"type\":\"string\"},"
                + "{\"name\":\"d32\",\"type\":[\"null\",\"int\"],\"default\":null},"
                + "{\"name\":\"d64\",\"type\":[\"null\",\"long\"],\"default\":null},"
                + "{\"name\":\"d0\",\"type\":[\"null\",\"int\"],\"default\":null},"
                + "{\"name\":\"dbin\",\"type\":[\"null\","
                + "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":10,\"scale\":2}],\"default\":null},"
                + "{\"name\":\"d128\",\"type\":[\"null\","
                + "{\"type\":\"fixed\",\"name\":\"d128_fixed\",\"size\":16,"
                + "\"logicalType\":\"decimal\",\"precision\":20,\"scale\":2}],\"default\":null},"
                + "{\"name\":\"ts\",\"type\":[\"null\","
                + "{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}],\"default\":null}]}";
        commitHudiFile(metaClient, instant, fileName, avroSchema);

        MessageType footerSchema = ParquetFileReader.readFooter(writeConf, hadoopPath)
                .getFileMetaData().getSchema();
        Assertions.assertEquals(PrimitiveType.PrimitiveTypeName.INT32,
                footerSchema.getType("d32").asPrimitiveType().getPrimitiveTypeName());
        Assertions.assertEquals(PrimitiveType.PrimitiveTypeName.INT64,
                footerSchema.getType("d64").asPrimitiveType().getPrimitiveTypeName());
        Assertions.assertEquals(PrimitiveType.PrimitiveTypeName.INT32,
                footerSchema.getType("d0").asPrimitiveType().getPrimitiveTypeName());
        Assertions.assertEquals(PrimitiveType.PrimitiveTypeName.BINARY,
                footerSchema.getType("dbin").asPrimitiveType().getPrimitiveTypeName());
        Assertions.assertEquals(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
                footerSchema.getType("d128").asPrimitiveType().getPrimitiveTypeName());

        String columns = "_hoodie_commit_time,_hoodie_commit_seqno,_hoodie_record_key,"
                + "_hoodie_partition_path,_hoodie_file_name,d32,d64,d0,dbin,d128,ts";
        String columnTypes = "string,string,string,string,string,"
                + "decimal(9,2),decimal(18,2),decimal(9,0),decimal(10,2),decimal(20,2),timestamp";
        JobConf conf = new JobConf(false);
        conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        conf.set("columns", columns);
        conf.set("columns.types", columnTypes);
        conf.set("hive.io.file.readcolumn.names", "d32,d64,d0,dbin,d128,ts");
        conf.set("hive.io.file.readcolumn.ids", "5,6,7,8,9,10");
        conf.set("hive.io.file.read.all.columns", "false");
        Assertions.assertTrue(HoodieColumnProjectionUtils.supportTimestamp(conf));

        Properties properties = new Properties();
        properties.setProperty("columns", columns);
        properties.setProperty("columns.types", columnTypes);
        ParquetHiveSerDe serde = new ParquetHiveSerDe();
        serde.initialize(conf, properties);
        StructObjectInspector rowInspector = (StructObjectInspector) serde.getObjectInspector();
        List<String> names = Arrays.asList("d32", "d64", "d0", "dbin", "d128");
        List<ColumnType> dorisTypes = Arrays.asList(
                ColumnType.parseType("d32", "decimal(9,2)"),
                ColumnType.parseType("d64", "decimal(18,2)"),
                ColumnType.parseType("d0", "decimal(9,0)"),
                ColumnType.parseType("dbin", "decimal(10,2)"),
                ColumnType.parseType("d128", "decimal(20,2)"));
        VectorColumn[] columnsOut = new VectorColumn[names.size()];
        try {
            for (int c = 0; c < names.size(); c++) {
                columnsOut[c] = VectorColumn.createWritableColumn(dorisTypes.get(c), 4);
            }
            try (RecordReader<NullWritable, ArrayWritable> reader = new HoodieParquetInputFormat()
                    .getRecordReader(new FileSplit(hadoopPath, 0, Files.size(file), new String[0]),
                            conf, Reporter.NULL)) {
                ArrayWritable writable = reader.createValue();
                NullWritable key = reader.createKey();
                HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC);
                int rows = 0;
                while (reader.next(key, writable)) {
                    Object rowData = serde.deserialize(writable);
                    for (int c = 0; c < names.size(); c++) {
                        StructField field = rowInspector.getStructFieldRef(names.get(c));
                        Object fieldData = rowInspector.getStructFieldData(rowData, field);
                        if (rows < 3) {
                            Class<?> expectedCarrier = (c == 0 || c == 2) ? IntWritable.class
                                    : (c == 1 ? LongWritable.class : HiveDecimalWritable.class);
                            Assertions.assertInstanceOf(expectedCarrier, fieldData,
                                    "Unexpected carrier for " + names.get(c) + " row " + rows);
                        } else {
                            Assertions.assertNull(fieldData);
                        }
                        value.setField(dorisTypes.get(c), field.getFieldObjectInspector());
                        value.setRow(fieldData);
                        columnsOut[c].appendValue(value);
                    }
                    rows++;
                }
                Assertions.assertEquals(4, rows);
                Assertions.assertArrayEquals(expectedD32, columnsOut[0].getDecimalColumn(0, 4));
                Assertions.assertArrayEquals(expectedD64, columnsOut[1].getDecimalColumn(0, 4));
                Assertions.assertArrayEquals(expectedD0, columnsOut[2].getDecimalColumn(0, 4));
                Assertions.assertArrayEquals(expectedDBin, columnsOut[3].getDecimalColumn(0, 4));
                Assertions.assertArrayEquals(expectedD128, columnsOut[4].getDecimalColumn(0, 4));
            }
        } finally {
            for (VectorColumn column : columnsOut) {
                if (column != null) {
                    column.close();
                }
            }
        }
    }

    private static void commitHudiFile(HoodieTableMetaClient metaClient, String instant, String fileName,
            String avroSchema) {
        HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
        InstantGenerator instants = metaClient.getInstantGenerator();
        timeline.createNewInstant(
                instants.createNewInstant(State.REQUESTED, HoodieTimeline.COMMIT_ACTION, instant));
        timeline.transitionRequestedToInflight(
                instants.createNewInstant(State.REQUESTED, HoodieTimeline.COMMIT_ACTION, instant),
                Option.empty());
        HoodieWriteStat stat = new HoodieWriteStat();
        stat.setFileId("00000000-0000-0000-0000-000000000001");
        stat.setPath(fileName);
        stat.setPartitionPath("");
        HoodieCommitMetadata metadata = new HoodieCommitMetadata();
        metadata.setOperationType(WriteOperationType.INSERT);
        metadata.addMetadata(HoodieCommitMetadata.SCHEMA_KEY, avroSchema);
        metadata.addWriteStat("", stat);
        timeline.saveAsComplete(
                instants.createNewInstant(State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, instant),
                Option.of(metadata));
    }

    private static byte[] toFixedBytes(BigDecimal value, int length) {
        byte[] raw = value.unscaledValue().toByteArray();
        byte[] padded = new byte[length];
        if (value.signum() < 0) {
            Arrays.fill(padded, (byte) -1);
        }
        System.arraycopy(raw, 0, padded, length - raw.length, raw.length);
        return padded;
    }
}
