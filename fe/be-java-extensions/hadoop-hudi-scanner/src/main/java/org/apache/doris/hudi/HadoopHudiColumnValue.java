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

import org.apache.doris.jni.spi.vec.ColumnType;
import org.apache.doris.jni.spi.vec.ColumnValue;

import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.serde2.io.TimestampWritableV2;
import org.apache.hadoop.hive.serde2.objectinspector.ListObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.MapObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.StructField;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.DateObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.TimestampObjectInspector;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class HadoopHudiColumnValue implements ColumnValue {
    private ColumnType dorisType;
    private ObjectInspector fieldInspector;
    private Object fieldData;
    private final ZoneId zoneId;

    private final boolean strictCast;
    private UUID parsedUuid;

    public HadoopHudiColumnValue(ZoneId zoneId) {
        this(zoneId, true);
    }

    HadoopHudiColumnValue(ZoneId zoneId, boolean strictCast) {
        this.strictCast = strictCast;
        this.zoneId = zoneId;
    }

    public void setRow(Object record) {
        this.fieldData = record;
        parsedUuid = null;
    }

    public void setField(ColumnType dorisType, ObjectInspector fieldInspector) {
        this.dorisType = dorisType;
        this.fieldInspector = fieldInspector;
    }

    private Object inspectObject() {
        return ((PrimitiveObjectInspector) fieldInspector).getPrimitiveJavaObject(fieldData);
    }

    @Override
    public boolean getBoolean() {
        return (boolean) inspectObject();
    }

    @Override
    public short getShort() {
        return (short) inspectObject();
    }

    @Override
    public int getInt() {
        return (int) inspectObject();
    }

    @Override
    public float getFloat() {
        return (float) inspectObject();
    }

    @Override
    public long getLong() {
        return (long) inspectObject();
    }

    @Override
    public double getDouble() {
        return (double) inspectObject();
    }

    @Override
    public String getString() {
        return inspectObject().toString();
    }

    @Override
    public byte[] getBytes() {
        return (byte[]) inspectObject();
    }

    @Override
    public UUID getUuid() {
        if (parsedUuid == null) {
            parsedUuid = readUuid();
        }
        return parsedUuid;
    }

    private UUID readUuid() {
        // Older log records can still carry Text even when the normalized Hive schema is binary.
        if (fieldData instanceof Text) {
            return parseUuidText(fieldData.toString());
        }
        // A Hive string inspector decodes UUID-annotated FIXED bytes as UTF-8 and loses their identity.
        // The writable's capacity may exceed its logical length, so inspect only the valid bytes.
        if (fieldData instanceof BytesWritable) {
            BytesWritable writable = (BytesWritable) fieldData;
            return uuidFromBytes(writable.getBytes(), writable.getLength());
        }
        Object value = inspectObject();
        if (value instanceof byte[]) {
            byte[] bytes = (byte[]) value;
            return uuidFromBytes(bytes, bytes.length);
        }
        return parseUuidText(value.toString());
    }

    private UUID uuidFromBytes(byte[] bytes, int length) {
        if (length == 16) {
            // Avro FIXED uses network byte order, independently of the JNI vector's native layout.
            ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, length);
            return new UUID(buffer.getLong(), buffer.getLong());
        }
        // A binary Hive inspector may expose an original Parquet STRING as UTF-8 bytes.
        return parseUuidText(new String(bytes, 0, length, StandardCharsets.UTF_8));
    }


    private UUID parseUuidText(String text) {
        // Native UUID casts accept exactly 32 ASCII hex digits, optionally in canonical groups.
        // UUID.fromString also accepts short groups, and rejects the compact spelling.
        boolean dashed = text.length() == 36;
        if (dashed || text.length() == 32) {
            long high = 0;
            long low = 0;
            int digits = 0;
            for (int i = 0; i < text.length(); i++) {
                char c = text.charAt(i);
                if (dashed && (i == 8 || i == 13 || i == 18 || i == 23)) {
                    if (c != '-') {
                        break;
                    }
                    continue;
                }
                int nibble = c < 128 ? Character.digit(c, 16) : -1;
                if (nibble < 0) {
                    break;
                }
                if (digits++ < 16) {
                    high = (high << 4) | nibble;
                } else {
                    low = (low << 4) | nibble;
                }
            }
            if (digits == 32) {
                return new UUID(high, low);
            }
        }
        if (strictCast) {
            throw new IllegalArgumentException("Invalid UUID string");
        }
        return null;
    }

    @Override
    public byte getByte() {
        throw new UnsupportedOperationException("Hoodie type does not support tinyint");
    }

    @Override
    public LocalDateTime getTimeStampTz() {
        // Different Hudi readers expose the same instant through different physical carriers.
        Instant instant;
        if (fieldData instanceof Timestamp) {
            instant = ((Timestamp) fieldData).toInstant();
        } else if (fieldData instanceof TimestampWritableV2) {
            org.apache.hadoop.hive.common.type.Timestamp timestamp =
                    ((TimestampObjectInspector) fieldInspector).getPrimitiveJavaObject(fieldData);
            instant = Instant.ofEpochSecond(timestamp.toEpochSecond(), timestamp.getNanos());
        } else {
            long value = ((LongWritable) fieldData).get();
            long units = dorisType.getPrecision() == 3 ? 1000L : 1_000_000L;
            instant = Instant.ofEpochSecond(Math.floorDiv(value, units),
                    Math.floorMod(value, units) * (1_000_000_000L / units));
        }
        return LocalDateTime.ofInstant(instant, java.time.ZoneOffset.UTC);
    }

    @Override
    public BigDecimal getDecimal() {
        // Parquet INT32/INT64 decimals lose their decimal logical type in HoodieAvroParquetReader
        // (AvroSchemaConverter maps them to INT/LONG), arriving as unscaled IntWritable/LongWritable
        // while the Hive inspector still expects HiveDecimalWritable.
        if (fieldData instanceof LongWritable) {
            return BigDecimal.valueOf(((LongWritable) fieldData).get(), dorisType.getScale());
        }
        if (fieldData instanceof IntWritable) {
            return BigDecimal.valueOf(((IntWritable) fieldData).get(), dorisType.getScale());
        }
        return ((HiveDecimal) inspectObject()).bigDecimalValue();
    }

    @Override
    public LocalDate getDate() {
        return LocalDate.ofEpochDay((((DateObjectInspector) fieldInspector).getPrimitiveJavaObject(fieldData))
                .toEpochDay());
    }

    @Override
    public LocalDateTime getDateTime() {
        if (fieldData instanceof Timestamp) {
            return ((Timestamp) fieldData).toLocalDateTime();
        }
        // DATETIMEV2 now denotes local-timestamp annotations: decode their fields without a zone shift.
        return getTimeStampTz();
    }

    @Override
    public boolean canGetStringAsBytes() {
        return false;
    }

    @Override
    public boolean isNull() {
        return fieldData == null || (dorisType.getType() == ColumnType.Type.UUID && getUuid() == null);
    }

    @Override
    public BigInteger getBigInteger() {
        throw new UnsupportedOperationException("Hoodie type does not support largeint");
    }

    @Override
    public byte[] getStringAsBytes() {
        throw new UnsupportedOperationException("Hoodie type does not support getStringAsBytes");
    }

    @Override
    public void unpackArray(List<ColumnValue> values) {
        ListObjectInspector inspector = (ListObjectInspector) fieldInspector;
        List<?> items = inspector.getList(fieldData);
        ObjectInspector itemInspector = inspector.getListElementObjectInspector();
        for (int i = 0; i < items.size(); i++) {
            Object item = items.get(i);
            HadoopHudiColumnValue childValue = new HadoopHudiColumnValue(zoneId, strictCast);
            childValue.setRow(item);
            childValue.setField(dorisType.getChildTypes().get(0), itemInspector);
            values.add(childValue);
        }
    }

    @Override
    public void unpackMap(List<ColumnValue> keys, List<ColumnValue> values) {
        MapObjectInspector inspector = (MapObjectInspector) fieldInspector;
        ObjectInspector keyObjectInspector = inspector.getMapKeyObjectInspector();
        ObjectInspector valueObjectInspector = inspector.getMapValueObjectInspector();
        for (Map.Entry kv : inspector.getMap(fieldData).entrySet()) {
            HadoopHudiColumnValue key = new HadoopHudiColumnValue(zoneId, strictCast);
            key.setRow(kv.getKey());
            key.setField(dorisType.getChildTypes().get(0), keyObjectInspector);
            keys.add(key);

            HadoopHudiColumnValue value = new HadoopHudiColumnValue(zoneId, strictCast);
            value.setRow(kv.getValue());
            value.setField(dorisType.getChildTypes().get(1), valueObjectInspector);
            values.add(value);
        }
    }

    @Override
    public void unpackStruct(List<Integer> structFieldIndex, List<ColumnValue> values) {
        StructObjectInspector inspector = (StructObjectInspector) fieldInspector;
        List<? extends StructField> fields = inspector.getAllStructFieldRefs();
        for (int i = 0; i < structFieldIndex.size(); i++) {
            Integer idx = structFieldIndex.get(i);
            HadoopHudiColumnValue value = new HadoopHudiColumnValue(zoneId, strictCast);
            Object obj = null;
            if (idx != null) {
                StructField sf = fields.get(idx);
                obj = inspector.getStructFieldData(fieldData, sf);
            }
            value.setRow(obj);
            value.setField(dorisType.getChildTypes().get(i), fields.get(i).getFieldObjectInspector());
            values.add(value);
        }
    }
}
