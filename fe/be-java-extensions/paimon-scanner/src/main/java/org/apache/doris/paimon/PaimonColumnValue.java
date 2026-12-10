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

package org.apache.doris.paimon;

import org.apache.doris.jni.spi.vec.ColumnType;
import org.apache.doris.jni.spi.vec.ColumnValue;
import org.apache.doris.jni.spi.vec.FileValue;

import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.BlobRef;
import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.variant.Variant;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.VectorType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PaimonColumnValue implements ColumnValue {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonColumnValue.class);
    static final long DEFAULT_BLOB_MAX_SIZE = 10L * 1024 * 1024;
    private static final Map<String, String> DORIS_TIME_ZONE_ALIASES;

    static {
        Map<String, String> aliases = new HashMap<>(ZoneId.SHORT_IDS);
        // The scanner cannot depend on FE's TimeUtils, so keep its accepted aliases and CST
        // interpretation identical at this JNI boundary.
        aliases.put("CST", "Asia/Shanghai");
        aliases.put("PRC", "Asia/Shanghai");
        aliases.put("UTC", "UTC");
        aliases.put("GMT", "UTC");
        DORIS_TIME_ZONE_ALIASES = Collections.unmodifiableMap(aliases);
    }

    private int idx;
    private DataGetters record;
    private ColumnType dorisType;
    private DataType dataType;
    private ZoneId timeZone;
    private PaimonVariantProjection variantProjection;
    private Variant materializedVariant;
    private boolean blobAsDescriptor;
    private long blobMaxSize = DEFAULT_BLOB_MAX_SIZE;
    // Keep these caches lazy so scalar columns do not pay for complex-type reuse bookkeeping.
    private List<PaimonColumnValue> arrayValues;
    private List<PaimonColumnValue> mapKeys;
    private List<PaimonColumnValue> mapValues;
    private List<PaimonColumnValue> structValues;

    public PaimonColumnValue() {
    }

    public PaimonColumnValue(DataGetters record, int idx, ColumnType columnType, DataType dataType, String timeZone) {
        this(record, idx, columnType, dataType, resolveTimeZone(timeZone));
    }

    private PaimonColumnValue(
            DataGetters record, int idx, ColumnType columnType, DataType dataType, ZoneId timeZone) {
        this.idx = idx;
        this.record = record;
        this.dorisType = columnType;
        this.dataType = dataType;
        this.timeZone = timeZone;
    }

    public void setIdx(int idx, ColumnType dorisType, DataType dataType) {
        setIdx(idx, dorisType, dataType, null);
    }

    public void setIdx(int idx, ColumnType dorisType, DataType dataType,
            PaimonVariantProjection variantProjection) {
        this.idx = idx;
        this.dorisType = dorisType;
        this.dataType = dataType;
        this.variantProjection = variantProjection;
        this.materializedVariant = null;
    }

    public void setOffsetRow(InternalRow record) {
        this.record = record;
        this.materializedVariant = null;
    }

    public void setTimeZone(String timeZone) {
        this.timeZone = resolveTimeZone(timeZone);
    }

    public void setBlobAsDescriptor(boolean blobAsDescriptor) {
        this.blobAsDescriptor = blobAsDescriptor;
    }

    public void setBlobMaxSize(long blobMaxSize) {
        this.blobMaxSize = blobMaxSize;
    }

    @Override
    public boolean canGetStringAsBytes() {
        return true;
    }

    @Override
    public boolean getBoolean() {
        return record.getBoolean(idx);
    }

    @Override
    public byte getByte() {
        return record.getByte(idx);
    }

    @Override
    public short getShort() {
        return record.getShort(idx);
    }

    @Override
    public int getInt() {
        return record.getInt(idx);
    }

    @Override
    public float getFloat() {
        return record.getFloat(idx);
    }

    @Override
    public long getLong() {
        return record.getLong(idx);
    }

    @Override
    public double getDouble() {
        return record.getDouble(idx);
    }

    @Override
    public BigInteger getBigInteger() {
        return BigInteger.valueOf(record.getInt(idx));
    }

    @Override
    public BigDecimal getDecimal() {
        // Paimon decodes compact decimals from the physical unscaled value using the
        // precision and scale supplied here. During schema evolution those values belong to
        // the record's Paimon type, while dorisType is the destination type. Passing the
        // destination scale interprets an old value such as 1.20 as 0.120.
        DecimalType decimalType = (DecimalType) dataType;
        return record.getDecimal(idx, decimalType.getPrecision(), decimalType.getScale()).toBigDecimal();
    }

    @Override
    public String getString() {
        return record.getString(idx).toString();
    }

    @Override
    public byte[] getStringAsBytes() {
        return record.getString(idx).toBytes();
    }

    @Override
    public LocalDate getDate() {
        return LocalDate.ofEpochDay(record.getInt(idx));
    }

    @Override
    public LocalDateTime getDateTime() {
        Timestamp ts = truncateTimestampPrecision(
                record.getTimestamp(idx, getPaimonTimestampPrecision()));
        if (dataType instanceof LocalZonedTimestampType) {
            // Paimon stores TIMESTAMP_LTZ as an epoch instant, so convert it directly in the cached session zone.
            return LocalDateTime.ofInstant(ts.toInstant(), timeZone);
        } else {
            return ts.toLocalDateTime();
        }
    }

    @Override
    public LocalDateTime getTimeStampTz() {
        Timestamp ts = truncateTimestampPrecision(
                record.getTimestamp(idx, getPaimonTimestampPrecision()));
        // Timestamp's local representation is identical to converting its epoch instant in UTC.
        return ts.toLocalDateTime();
    }

    Timestamp truncateTimestampPrecision(Timestamp timestamp) {
        if (!(dataType instanceof TimestampType) && !(dataType instanceof LocalZonedTimestampType)) {
            return timestamp;
        }
        int precision = dorisType.getPrecision();
        return truncateTimestampPrecision(timestamp, precision);
    }

    static Timestamp truncateTimestampPrecision(Timestamp timestamp, int precision) {
        long divisor = 1;
        for (int i = precision; i < 9; ++i) {
            divisor *= 10;
        }
        long nano = Math.floorMod(timestamp.getMillisecond(), 1000L) * 1_000_000L
                + timestamp.getNanoOfMillisecond();
        if (nano % divisor == 0) {
            return timestamp;
        }
        LocalDateTime value = timestamp.toLocalDateTime();
        int truncatedNano = (int) (nano / divisor * divisor);
        return Timestamp.fromLocalDateTime(value.withNano(truncatedNano));
    }

    private int getPaimonTimestampPrecision() {
        if (dataType instanceof TimestampType) {
            return ((TimestampType) dataType).getPrecision();
        }
        if (dataType instanceof LocalZonedTimestampType) {
            return ((LocalZonedTimestampType) dataType).getPrecision();
        }
        return dorisType.getPrecision();
    }

    @Override
    public boolean isNull() {
        boolean isNull = record.isNullAt(idx);
        if (isNull) {
            // A null complex value has no live descendants; release wrappers retained by its prior row.
            clearChildCaches();
        }
        return isNull;
    }

    @Override
    public byte[] getBytes() {
        return record.getBinary(idx);
    }

    @Override
    public byte[] getVariantMetadata() {
        return getVariant().metadata();
    }

    @Override
    public byte[] getVariantValue() {
        return getVariant().value();
    }

    private Variant getVariant() {
        if (variantProjection == null) {
            return record.getVariant(idx);
        }
        if (materializedVariant == null) {
            materializedVariant = variantProjection.materialize(record, idx);
        }
        return materializedVariant;
    }

    @Override
    public void unpackArray(List<ColumnValue> values) {
        boolean vector = dataType instanceof VectorType;
        InternalArray recordArray = vector ? record.getVector(idx) : record.getArray(idx);
        if (arrayValues == null) {
            arrayValues = new ArrayList<>();
        }
        ColumnType elementDorisType = dorisType.getChildTypes().get(0);
        DataType elementPaimonType = vector ? ((VectorType) dataType).getElementType()
                : ((ArrayType) dataType).getElementType();
        for (int i = 0; i < recordArray.size(); i++) {
            values.add(reuseColumnValue(arrayValues, i, (DataGetters) recordArray, i,
                    elementDorisType, elementPaimonType));
        }
        trimCache(arrayValues, recordArray.size());
    }

    @Override
    public void unpackMap(List<ColumnValue> keys, List<ColumnValue> values) {
        InternalMap map = record.getMap(idx);
        if (mapKeys == null) {
            mapKeys = new ArrayList<>();
            mapValues = new ArrayList<>();
        }
        InternalArray key = map.keyArray();
        ColumnType keyDorisType = dorisType.getChildTypes().get(0);
        DataType keyPaimonType = ((MapType) dataType).getKeyType();
        for (int i = 0; i < key.size(); i++) {
            keys.add(reuseColumnValue(mapKeys, i, (DataGetters) key, i,
                    keyDorisType, keyPaimonType));
        }
        trimCache(mapKeys, key.size());
        InternalArray value = map.valueArray();
        ColumnType valueDorisType = dorisType.getChildTypes().get(1);
        DataType valuePaimonType = ((MapType) dataType).getValueType();
        for (int i = 0; i < value.size(); i++) {
            values.add(reuseColumnValue(mapValues, i, (DataGetters) value, i,
                    valueDorisType, valuePaimonType));
        }
        trimCache(mapValues, value.size());
    }

    @Override
    public void unpackStruct(List<Integer> structFieldIndex, List<ColumnValue> values) {
        RowType rowType = (RowType) dataType;
        // Projection entries are original child indexes, so keep the full RowType arity.
        InternalRow row = record.getRow(idx, rowType.getFieldCount());
        if (structValues == null) {
            structValues = new ArrayList<>();
        }
        for (int i : structFieldIndex) {
            values.add(reuseColumnValue(structValues, i, row, i, dorisType.getChildTypes().get(i),
                    rowType.getFields().get(i).type()));
        }
    }

    @Override
    public FileValue getFile() {
        Blob blob = record.getBlob(idx);
        if (blobAsDescriptor) {
            // Use the SDK's typed descriptor API without reading the payload.
            BlobDescriptor descriptor = blob.toDescriptor();
            return new FileValue(descriptor.uri(), descriptor.offset(),
                    descriptor.length() < 0 ? null : descriptor.length(), null, null, null);
        }
        return new FileValue(null, null, null, null, null, readBlobPayload(blob));
    }

    private byte[] readBlobPayload(Blob blob) {
        long expectedLength = -1;
        if (blob instanceof BlobRef) {
            // Managed .blob references carry their length, so reject before opening the payload.
            expectedLength = blob.toDescriptor().length();
            checkBlobSize(expectedLength);
        }
        // External descriptors can have length -1. Read at most limit + 1 bytes,
        // checking before retaining each chunk instead of materializing the whole object.
        try (InputStream input = blob.newInputStream();
                ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[(int) Math.min(8192L, blobMaxSize + 1)];
            long total = 0;
            while (true) {
                int request = (int) Math.min(buffer.length, blobMaxSize - total + 1);
                int read = input.read(buffer, 0, request);
                if (read < 0) {
                    // BlobRef's stream forwards an underlying EOF even when its declared range
                    // is incomplete, for example length 11 with only 5 bytes left in the object.
                    if (expectedLength >= 0 && total != expectedLength) {
                        throw new EOFException("Incomplete Paimon BLOB: expected " + expectedLength
                                + " bytes but read " + total);
                    }
                    return output.toByteArray();
                }
                total += read;
                checkBlobSize(total);
                output.write(buffer, 0, read);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read Paimon BLOB column '" + dorisType.getName() + "'", e);
        }
    }

    private void checkBlobSize(long size) {
        if (size > blobMaxSize) {
            throw new IllegalArgumentException("Paimon BLOB column '" + dorisType.getName()
                    + "' inline size " + size + " bytes exceeds paimon_blob_max_size=" + blobMaxSize
                    + " bytes. Increase paimon_blob_max_size "
                    + "or use blob-as-descriptor=true");
        }
    }

    private PaimonColumnValue reuseColumnValue(
            List<PaimonColumnValue> cache, int cacheIndex, DataGetters childRecord, int childIndex,
            ColumnType childDorisType, DataType childPaimonType) {
        while (cache.size() <= cacheIndex) {
            cache.add(null);
        }
        PaimonColumnValue value = cache.get(cacheIndex);
        if (value == null) {
            value = new PaimonColumnValue(
                    childRecord, childIndex, childDorisType, childPaimonType, timeZone);
            cache.set(cacheIndex, value);
        } else {
            // VectorColumn consumes unpacked values synchronously, before this parent advances to another value.
            value.reset(childRecord, childIndex, childDorisType, childPaimonType, timeZone);
        }
        value.blobAsDescriptor = blobAsDescriptor;
        value.blobMaxSize = blobMaxSize;
        return value;
    }

    private void reset(
            DataGetters record, int idx, ColumnType dorisType, DataType dataType, ZoneId timeZone) {
        this.record = record;
        this.idx = idx;
        this.dorisType = dorisType;
        this.dataType = dataType;
        this.timeZone = timeZone;
        this.variantProjection = null;
        this.materializedVariant = null;
    }

    private static ZoneId resolveTimeZone(String timeZone) {
        return ZoneId.of(timeZone, DORIS_TIME_ZONE_ALIASES);
    }

    private static void trimCache(List<PaimonColumnValue> cache, int liveSize) {
        if (cache.size() > liveSize) {
            // Retain only wrappers addressable by the current container, not its historical maximum.
            cache.subList(liveSize, cache.size()).clear();
        }
    }

    private void clearChildCaches() {
        arrayValues = null;
        mapKeys = null;
        mapValues = null;
        structValues = null;
    }
}
