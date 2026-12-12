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

import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat;
import org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe;
import org.apache.hadoop.hive.ql.io.parquet.serde.primitive.ParquetPrimitiveInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.StructField;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.io.ArrayWritable;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;
import org.apache.hudi.hadoop.utils.HoodieRealtimeRecordReaderUtils;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

public class HudiUuidTransportTest {
    private static final UUID UUID_VALUE = UUID.fromString("fedcba98-7654-3210-8123-456789abcdef");

    private byte[] uuidBytes() {
        return ByteBuffer.allocate(16).putLong(UUID_VALUE.getMostSignificantBits())
                .putLong(UUID_VALUE.getLeastSignificantBits()).array();
    }

    @Test
    public void testBinaryAndTextUuidCarriers() {
        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC);
        value.setField(ColumnType.parseType("id", "uuid"),
                PrimitiveObjectInspectorFactory.writableBinaryObjectInspector);
        BytesWritable padded = new BytesWritable(uuidBytes());
        padded.setCapacity(64);
        for (Object carrier : Arrays.asList(padded, new Text(UUID_VALUE.toString()),
                new BytesWritable(UUID_VALUE.toString().getBytes(StandardCharsets.UTF_8)))) {
            value.setRow(carrier);
            Assertions.assertEquals(UUID_VALUE, value.getUuid());
        }
        value.setField(ColumnType.parseType("id", "uuid"),
                PrimitiveObjectInspectorFactory.javaByteArrayObjectInspector);
        value.setRow(uuidBytes());
        Assertions.assertEquals(UUID_VALUE, value.getUuid());
        value.setField(ColumnType.parseType("id", "uuid"),
                PrimitiveObjectInspectorFactory.javaStringObjectInspector);
        value.setRow(UUID_VALUE.toString());
        Assertions.assertEquals(UUID_VALUE, value.getUuid());
        value.setField(ColumnType.parseType("id", "uuid"),
                PrimitiveObjectInspectorFactory.javaByteArrayObjectInspector);
        value.setRow(new byte[8]);
        Assertions.assertThrows(IllegalArgumentException.class, value::getUuid);
    }

    @Test
    public void testUuidTextUsesNativeCastGrammar() {
        for (boolean strict : new boolean[] {false, true}) {
            HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC, strict);
            value.setField(ColumnType.parseType("id", "uuid"),
                    PrimitiveObjectInspectorFactory.writableStringObjectInspector);
            for (String text : Arrays.asList(UUID_VALUE.toString(), UUID_VALUE.toString().replace("-", ""))) {
                value.setRow(new Text(text));
                Assertions.assertFalse(value.isNull());
                Assertions.assertEquals(UUID_VALUE, value.getUuid());
            }
            for (String text : Arrays.asList("1-1-1-1-1", UUID_VALUE.toString().replace('0', (char) 0xff10))) {
                value.setRow(new Text(text));
                if (strict) {
                    Assertions.assertThrows(IllegalArgumentException.class, value::isNull);
                } else {
                    Assertions.assertTrue(value.isNull());
                }
            }
        }
    }

    @Test
    public void testBinaryUuidBeforeHiveStringInspection() {
        HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC);
        value.setField(ColumnType.parseType("id", "uuid"),
                ParquetPrimitiveInspectorFactory.parquetStringInspector);
        for (UUID expected : Arrays.asList(UUID_VALUE, new UUID(0, 0), new UUID(-1, -1))) {
            byte[] bytes = ByteBuffer.allocate(16).putLong(expected.getMostSignificantBits())
                    .putLong(expected.getLeastSignificantBits()).array();
            BytesWritable padded = new BytesWritable(bytes);
            padded.setCapacity(64);
            value.setRow(padded);
            Assertions.assertEquals(expected, value.getUuid());
        }
        value.setRow(new BytesWritable(UUID_VALUE.toString().getBytes(StandardCharsets.UTF_8)));
        Assertions.assertEquals(UUID_VALUE, value.getUuid());
    }

    @Test
    public void testNestedUuidThroughHudiWritableSerdeAndJniVector() throws Exception {
        OffHeap.setTesting();
        for (boolean fixed : new boolean[] {false, true}) {
            Schema uuid = LogicalTypes.uuid().addToSchema(fixed
                    ? Schema.createFixed("uuid_fixed", null, null, 16) : Schema.create(Schema.Type.STRING));
            Schema nullable = Schema.createUnion(Schema.create(Schema.Type.NULL), uuid);
            Schema array = Schema.createArray(nullable);
            Schema record = Schema.createRecord("uuid_record", null, null, false);
            record.setFields(Arrays.asList(new Schema.Field("ids", array),
                    new Schema.Field("by_name", Schema.createMap(nullable)), new Schema.Field("id", nullable)));
            Object id = fixed ? new GenericData.Fixed(uuid, uuidBytes()) : UUID_VALUE.toString();
            GenericData.Record row = new GenericData.Record(record);
            row.put("ids", new GenericData.Array<>(array, Arrays.asList(id, null)));
            Map<String, Object> byName = new HashMap<>();
            byName.put("present", id);
            byName.put("absent", null);
            row.put("by_name", byName);
            row.put("id", null);
            ParquetHiveSerDe serde = new ParquetHiveSerDe();
            Properties properties = new Properties();
            properties.setProperty("columns", "value");
            properties.setProperty("columns.types", "struct<ids:array<binary>,by_name:map<string,binary>,id:binary>");
            serde.initialize(new Configuration(false), properties);
            StructObjectInspector inspector = (StructObjectInspector) serde.getObjectInspector();
            StructField field = inspector.getStructFieldRef("value");
            HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC);
            ColumnType type = ColumnType.parseType("value", "struct<ids:array<uuid>,by_name:map<string,uuid>,id:uuid>");
            value.setField(type, field.getFieldObjectInspector());
            value.setRow(HoodieRealtimeRecordReaderUtils.avroToArrayWritable(row, record));
            VectorColumn column = VectorColumn.createWritableColumn(type, 1);
            try {
                column.appendValue(value);
                Map<?, ?> restored = column.getStructColumn(0, 1)[0];
                Assertions.assertEquals(Arrays.asList(UUID_VALUE, null), restored.get("ids"));
                Assertions.assertEquals(UUID_VALUE, ((Map<?, ?>) restored.get("by_name")).get("present"));
                Assertions.assertNull(((Map<?, ?>) restored.get("by_name")).get("absent"));
                Assertions.assertNull(restored.get("id"));
            } finally {
                column.close();
            }
        }
    }

    @Test
    public void testParquetStringAndFixedUuidWithNormalizedHiveSchema() throws Exception {
        assertParquetUuidTransport(false, false, "binary");
        assertParquetUuidTransport(true, false, "binary");
    }

    @Test
    public void testParquetUuidAnnotationWithHiveStringInspector() throws Exception {
        assertParquetUuidTransport(false, true, "string");
    }

    private void assertParquetUuidTransport(boolean fixed, boolean writeUuid, String hiveType) throws Exception {
        Path directory = Files.createTempDirectory("hudi-uuid");
        try {
            Path file = directory.resolve(fixed + ".parquet");
            Schema uuid = LogicalTypes.uuid().addToSchema(fixed
                    ? Schema.createFixed("uuid_fixed", null, null, 16) : Schema.create(Schema.Type.STRING));
            Schema record = Schema.createRecord("uuid_record", null, null, false);
            record.setFields(Arrays.asList(new Schema.Field("id", uuid)));
            GenericRecord row = new GenericData.Record(record);
            row.put("id", fixed ? new GenericData.Fixed(uuid, uuidBytes()) : UUID_VALUE.toString());
            JobConf conf = new JobConf(false);
            conf.setBoolean("parquet.avro.write-parquet-uuid", writeUuid);
            conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
            org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.toUri());
            try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(hadoopPath)
                    .withSchema(record).withConf(conf).build()) {
                writer.write(row);
            }
            if (writeUuid) {
                org.apache.parquet.schema.PrimitiveType physical = ParquetFileReader.readFooter(conf, hadoopPath)
                        .getFileMetaData().getSchema().getType("id").asPrimitiveType();
                Assertions.assertEquals(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
                        physical.getPrimitiveTypeName());
                Assertions.assertEquals(16, physical.getTypeLength());
                Assertions.assertEquals(org.apache.parquet.schema.LogicalTypeAnnotation.uuidType(),
                        physical.getLogicalTypeAnnotation());
            }
            conf.set("columns", "id");
            conf.set("columns.types", hiveType);
            conf.set("hive.io.file.read.all.columns", "true");
            Properties properties = new Properties();
            properties.setProperty("columns", "id");
            properties.setProperty("columns.types", hiveType);
            ParquetHiveSerDe serde = new ParquetHiveSerDe();
            serde.initialize(conf, properties);
            StructObjectInspector inspector = (StructObjectInspector) serde.getObjectInspector();
            StructField field = inspector.getStructFieldRef("id");
            try (RecordReader<NullWritable, ArrayWritable> reader = new MapredParquetInputFormat()
                    .getRecordReader(new FileSplit(hadoopPath, 0, Files.size(file), new String[0]),
                            conf, Reporter.NULL)) {
                ArrayWritable writable = reader.createValue();
                Assertions.assertTrue(reader.next(reader.createKey(), writable));
                HadoopHudiColumnValue value = new HadoopHudiColumnValue(ZoneOffset.UTC);
                value.setField(ColumnType.parseType("id", "uuid"), field.getFieldObjectInspector());
                value.setRow(inspector.getStructFieldData(serde.deserialize(writable), field));
                Assertions.assertEquals(UUID_VALUE, value.getUuid());
                Assertions.assertFalse(reader.next(reader.createKey(), writable));
            } finally {
                Files.deleteIfExists(file);
            }
        } finally {
            try (java.util.stream.Stream<Path> files = Files.list(directory)) {
                for (Path file : (Iterable<Path>) files::iterator) {
                    Files.deleteIfExists(file);
                }
            }
            Files.delete(directory);
        }
    }

    @Test
    public void testScannerUsesRequestedJniTypesInsteadOfHiveCarriers() throws Exception {
        Map<String, String> params = new HashMap<>();
        params.put("data_file_length", "0");
        params.put("serde", ParquetHiveSerDe.class.getName());
        params.put("required_fields", "ids,id");
        params.put("columns_types", "array<uuid>#uuid");
        params.put("hudi_column_names", "id,unused,ids");
        params.put("hudi_column_types", "binary#string#array<binary>");
        HadoopHudiJniScanner scanner = new HadoopHudiJniScanner(1, params);
        Method init = HadoopHudiJniScanner.class.getDeclaredMethod("initRequiredColumnsAndTypes");
        init.setAccessible(true);
        init.invoke(scanner);
        Field types = HadoopHudiJniScanner.class.getDeclaredField("requiredTypes");
        types.setAccessible(true);
        ColumnType[] actual = (ColumnType[]) types.get(scanner);
        Assertions.assertEquals(ColumnType.Type.UUID, actual[0].getChildTypes().get(0).getType());
        Assertions.assertEquals(ColumnType.Type.UUID, actual[1].getType());
        Field ids = HadoopHudiJniScanner.class.getDeclaredField("requiredColumnIds");
        ids.setAccessible(true);
        Assertions.assertEquals(Arrays.asList(2, 0), ids.get(scanner));
        Method properties = HadoopHudiJniScanner.class.getDeclaredMethod("getReaderProperties");
        properties.setAccessible(true);
        Assertions.assertEquals("binary,string,array<binary>",
                ((Properties) properties.invoke(scanner)).getProperty("columns.types"));
        params.put("required_fields", "");
        params.put("columns_types", "");
        HadoopHudiJniScanner emptyScanner = new HadoopHudiJniScanner(1, params);
        init.invoke(emptyScanner);
        Assertions.assertEquals(0, ((ColumnType[]) types.get(emptyScanner)).length);
    }
}
