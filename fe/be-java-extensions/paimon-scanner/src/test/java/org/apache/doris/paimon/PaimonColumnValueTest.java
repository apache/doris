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

import org.apache.doris.jni.spi.utils.OffHeap;
import org.apache.doris.jni.spi.vec.ColumnType;
import org.apache.doris.jni.spi.vec.ColumnValue;
import org.apache.doris.jni.spi.vec.FileValue;
import org.apache.doris.jni.spi.vec.VectorTable;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BlobType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.types.VariantType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class PaimonColumnValueTest {

    @Test
    public void vectorReadAsArrayPreservesValuesAndRowReuse() {
        DataType vectorType = DataTypes.VECTOR(3, DataTypes.FLOAT());
        ColumnType columnType = PaimonTypeUtils.fromPaimonType("embedding", vectorType);
        Assertions.assertEquals(ColumnType.Type.ARRAY, columnType.getType());
        Assertions.assertEquals(ColumnType.Type.FLOAT, columnType.getChildTypes().get(0).getType());
        PaimonColumnValue value = new PaimonColumnValue(
                GenericRow.of(BinaryVector.fromPrimitiveArray(new float[] {1.5F, -2F, 0F})),
                0, columnType, vectorType, "UTC");
        List<ColumnValue> elements = new ArrayList<>();
        value.unpackArray(elements);
        Assertions.assertEquals(3, elements.size());
        Assertions.assertEquals(1.5F, elements.get(0).getFloat());
        Assertions.assertEquals(-2F, elements.get(1).getFloat());
        Assertions.assertEquals(0F, elements.get(2).getFloat());
        value.setOffsetRow(GenericRow.of((Object) null));
        Assertions.assertTrue(value.isNull());
        value.setOffsetRow(GenericRow.of(BinaryVector.fromPrimitiveArray(new float[] {3F, 4F, 5F})));
        elements.clear();
        value.unpackArray(elements);
        Assertions.assertEquals(3, elements.size());
        Assertions.assertEquals(3F, elements.get(0).getFloat());
        Assertions.assertEquals(5F, elements.get(2).getFloat());
    }

    private final RowType paimonStructType = RowType.of(
            new DataType[] {new IntType(), new VarCharType(), new BigIntType()},
            new String[] {"a", "b", "c"});
    private final ColumnType dorisStructType =
            ColumnType.parseType("s", "struct<a:int,b:string,c:bigint>");

    @Test
    public void testInlineFileContainsOnlyPayload() {
        byte[] payload = "hello world".getBytes(StandardCharsets.UTF_8);
        PaimonColumnValue value = createBlobValue(Blob.fromData(payload));
        FileValue file = value.getFile();
        Assertions.assertArrayEquals(payload, file.getInline());
        Assertions.assertNull(file.getUri());
        Assertions.assertNull(file.getOffset());
        Assertions.assertNull(file.getSize());
        Assertions.assertNull(file.getContentType());
        Assertions.assertNull(file.getChecksum());
        Assertions.assertTrue(PaimonTypeUtils.fromPaimonType("image", new BlobType()).isFile());
    }

    @Test
    public void testDescriptorDoesNotReadPayloadOrApplyInlineLimit() {
        for (long length : new long[] {11, -1}) {
            PaimonColumnValue value = createBlobValue(descriptorBlob(length));
            value.setBlobAsDescriptor(true);
            value.setBlobMaxSize(1);
            FileValue file = value.getFile();
            Assertions.assertEquals("file:/a.blob", file.getUri());
            Assertions.assertEquals(Long.valueOf(17), file.getOffset());
            Assertions.assertEquals(length < 0 ? null : Long.valueOf(length), file.getSize());
            Assertions.assertNull(file.getInline());
        }
    }

    @Test
    public void testInlineSizeLimitAndEmptyPayload() {
        PaimonColumnValue value = createBlobValue(Blob.fromData(new byte[] {1, 2}));
        value.setBlobMaxSize(2);
        Assertions.assertArrayEquals(new byte[] {1, 2}, value.getFile().getInline());
        value.setBlobMaxSize(1);
        Assertions.assertThrows(IllegalArgumentException.class, value::getFile);
        value.setOffsetRow(GenericRow.of(Blob.fromData(new byte[0])));
        Assertions.assertArrayEquals(new byte[0], value.getFile().getInline());
        value.setOffsetRow(GenericRow.of((Object) null));
        Assertions.assertTrue(value.isNull());
    }

    @Test
    public void testKnownLengthLimitCheckedBeforeReading() {
        PaimonColumnValue value = createBlobValue(descriptorBlob(11));
        value.setBlobMaxSize(10);
        Assertions.assertThrows(IllegalArgumentException.class, value::getFile);
    }

    @Test
    public void testKnownLengthBlobRejectsPrematureEof(@TempDir Path directory) throws Exception {
        for (long offset : new long[] {0, 7}) {
            Path file = directory.resolve("truncated-" + offset + ".blob");
            Files.write(file, ((offset == 0 ? "" : "prefix:") + "12345").getBytes(StandardCharsets.UTF_8));
            PaimonColumnValue value = createBlobValue(Blob.fromFile(
                    LocalFileIO.create(), file.toUri().toString(), offset, 11));
            value.setBlobMaxSize(11);
            UncheckedIOException error = Assertions.assertThrows(UncheckedIOException.class, value::getFile);
            Assertions.assertInstanceOf(EOFException.class, error.getCause());
            Assertions.assertTrue(error.getCause().getMessage().contains("expected 11"));
            Assertions.assertTrue(error.getCause().getMessage().contains("read 5"));
        }
    }

    @Test
    public void testKnownLengthBlobPreservesEmptyAndBoundedRanges(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("ranges.blob");
        Files.write(file, "prefix:12345:tail".getBytes(StandardCharsets.UTF_8));
        for (int length : new int[] {0, 3, 5}) {
            PaimonColumnValue value = createBlobValue(Blob.fromFile(
                    LocalFileIO.create(), file.toUri().toString(), 7, length));
            value.setBlobMaxSize(5);
            Assertions.assertArrayEquals("12345".substring(0, length).getBytes(StandardCharsets.UTF_8),
                    value.getFile().getInline());
        }
    }

    @Test
    public void testUnknownLengthBlobReadsToEofWithinLimit(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("unknown-length.blob");
        Files.write(file, "prefix:12345".getBytes(StandardCharsets.UTF_8));
        PaimonColumnValue value = createBlobValue(Blob.fromFile(
                LocalFileIO.create(), file.toUri().toString(), 7, -1));
        value.setBlobMaxSize(5);
        Assertions.assertArrayEquals("12345".getBytes(StandardCharsets.UTF_8), value.getFile().getInline());
        value.setBlobMaxSize(4);
        Assertions.assertThrows(IllegalArgumentException.class, value::getFile);
        value.setOffsetRow(GenericRow.of(Blob.fromFile(
                LocalFileIO.create(), file.toUri().toString(), Files.size(file), -1)));
        Assertions.assertArrayEquals(new byte[0], value.getFile().getInline());
    }

    @Test
    public void testNestedFileUsesFileGetter() {
        RowType rowType = RowType.of(new DataType[] {new BlobType()}, new String[] {"image"});
        PaimonColumnValue value = new PaimonColumnValue(
                GenericRow.of(GenericRow.of(Blob.fromData(new byte[] {42}))), 0,
                ColumnType.parseType("s", "struct<image:file>"), rowType, "UTC");
        List<ColumnValue> children = new ArrayList<>();
        value.unpackStruct(Collections.singletonList(0), children);
        Assertions.assertArrayEquals(new byte[] {42}, children.get(0).getFile().getInline());
    }

    @Test
    public void testAppendBlobThroughFileColumnValue() {
        OffHeap.setTesting();
        VectorTable table = VectorTable.createWritableTable(
                new ColumnType[] {ColumnType.parseType("image", "file")}, new String[] {"image"}, 1);
        try {
            byte[] payload = new byte[] {0, 42, (byte) 255};
            PaimonColumnValue value = createBlobValue(Blob.fromData(payload));
            table.appendData(0, value);
            value.setOffsetRow(GenericRow.of(descriptorBlob(11)));
            value.setBlobAsDescriptor(true);
            table.appendData(0, value);
            Assertions.assertArrayEquals(payload, table.getColumn(0).getFile(0).getInline());
            Assertions.assertEquals("file:/a.blob", table.getColumn(0).getFile(1).getUri());
            Assertions.assertNull(table.getColumn(0).getFile(1).getInline());
        } finally {
            table.close();
        }
    }

    @Test
    public void testCollectionBlobChildrenInheritLimitAndDescriptorMode() {
        Blob blob = descriptorBlob(11);
        PaimonColumnValue array = new PaimonColumnValue(
                GenericRow.of(new GenericArray(new Object[] {blob, null})), 0,
                ColumnType.parseType("images", "array<file>"), new ArrayType(new BlobType()), "UTC");
        Map<Object, Object> entries = new LinkedHashMap<>();
        entries.put(BinaryString.fromString("payload"), blob);
        PaimonColumnValue map = new PaimonColumnValue(GenericRow.of(new GenericMap(entries)), 0,
                ColumnType.parseType("images", "map<string,file>"),
                new MapType(new VarCharType(), new BlobType()), "UTC");
        for (PaimonColumnValue parent : Arrays.asList(array, map)) {
            List<ColumnValue> children = new ArrayList<>();
            parent.setBlobMaxSize(10);
            if (parent == array) {
                parent.unpackArray(children);
                Assertions.assertTrue(children.get(1).isNull());
            } else {
                parent.unpackMap(new ArrayList<>(), children);
            }
            // The descriptor's UriReader throws if a payload is opened before the limit check.
            Assertions.assertThrows(IllegalArgumentException.class, children.get(0)::getFile);
            parent.setBlobAsDescriptor(true);
            parent.setBlobMaxSize(1);
            children.clear();
            if (parent == array) {
                parent.unpackArray(children);
            } else {
                parent.unpackMap(new ArrayList<>(), children);
            }
            FileValue file = children.get(0).getFile();
            Assertions.assertEquals(Long.valueOf(11), file.getSize());
            Assertions.assertNull(file.getInline());
        }
    }

    private PaimonColumnValue createBlobValue(Blob blob) {
        return new PaimonColumnValue(GenericRow.of(blob), 0,
                ColumnType.parseType("image", "file"), new BlobType(), "UTC");
    }

    private Blob descriptorBlob(long length) {
        return Blob.fromDescriptor(uri -> {
            throw new AssertionError("Payload must not be read");
        }, new BlobDescriptor("file:/a.blob", 17, length));
    }

    @Test
    public void testUnpackNonLeadingStructField() {
        PaimonColumnValue structValue = createStructValue();
        List<ColumnValue> values = new ArrayList<>();

        structValue.unpackStruct(Collections.singletonList(2), values);

        Assertions.assertEquals(1, values.size());
        Assertions.assertEquals(100L, values.get(0).getLong());
    }

    @Test
    public void testUnpackNonContiguousStructFields() {
        PaimonColumnValue structValue = createStructValue();
        List<ColumnValue> values = new ArrayList<>();

        structValue.unpackStruct(Arrays.asList(0, 2), values);

        Assertions.assertEquals(2, values.size());
        Assertions.assertEquals(10, values.get(0).getInt());
        Assertions.assertEquals(100L, values.get(1).getLong());
    }

    @Test
    public void testUnpackCompleteStruct() {
        PaimonColumnValue structValue = createStructValue();
        List<ColumnValue> values = new ArrayList<>();

        structValue.unpackStruct(Arrays.asList(0, 1, 2), values);

        Assertions.assertEquals(3, values.size());
        Assertions.assertEquals(10, values.get(0).getInt());
        Assertions.assertEquals("x", values.get(1).getString());
        Assertions.assertEquals(100L, values.get(2).getLong());
    }

    @Test
    public void testGetVariantEncodedBytes() {
        GenericVariant variant = GenericVariant.fromJson("{\"a\":[1,null]}");
        PaimonColumnValue columnValue = new PaimonColumnValue(
                GenericRow.of(variant), 0, ColumnType.parseType("v", "variant"), new VariantType(), "UTC");

        Assertions.assertArrayEquals(variant.metadata(), columnValue.getVariantMetadata());
        Assertions.assertArrayEquals(variant.value(), columnValue.getVariantValue());
        Assertions.assertEquals(
                ColumnType.Type.VARIANT,
                PaimonTypeUtils.fromPaimonType("v", new VariantType()).getType());
    }

    @Test
    public void testReuseArrayElementsAcrossRows() {
        ArrayType paimonArrayType = new ArrayType(new IntType());
        ColumnType dorisArrayType = ColumnType.parseType("a", "array<int>");
        PaimonColumnValue arrayValue = new PaimonColumnValue(
                GenericRow.of(new GenericArray(new int[] {1, 2})), 0,
                dorisArrayType, paimonArrayType, "UTC");

        List<ColumnValue> firstValues = new ArrayList<>();
        arrayValue.unpackArray(firstValues);
        arrayValue.setOffsetRow(GenericRow.of(new GenericArray(new int[] {3, 4, 5})));
        List<ColumnValue> secondValues = new ArrayList<>();
        arrayValue.unpackArray(secondValues);

        Assertions.assertSame(firstValues.get(0), secondValues.get(0));
        Assertions.assertSame(firstValues.get(1), secondValues.get(1));
        Assertions.assertEquals(Arrays.asList(3, 4, 5), getInts(secondValues));

        arrayValue.setOffsetRow(GenericRow.of(new GenericArray(new int[] {6})));
        List<ColumnValue> thirdValues = new ArrayList<>();
        arrayValue.unpackArray(thirdValues);
        Assertions.assertSame(firstValues.get(0), thirdValues.get(0));
        Assertions.assertEquals(Collections.singletonList(6), getInts(thirdValues));
    }

    @Test
    public void testReuseMapEntriesAcrossRows() {
        MapType paimonMapType = new MapType(new IntType(), new BigIntType());
        ColumnType dorisMapType = ColumnType.parseType("m", "map<int,bigint>");
        PaimonColumnValue mapValue = new PaimonColumnValue(
                GenericRow.of(new GenericMap(linkedMap(1, 10L, 2, 20L))), 0,
                dorisMapType, paimonMapType, "UTC");

        List<ColumnValue> firstKeys = new ArrayList<>();
        List<ColumnValue> firstValues = new ArrayList<>();
        mapValue.unpackMap(firstKeys, firstValues);
        mapValue.setOffsetRow(GenericRow.of(new GenericMap(linkedMap(3, 30L, 4, 40L))));
        List<ColumnValue> secondKeys = new ArrayList<>();
        List<ColumnValue> secondValues = new ArrayList<>();
        mapValue.unpackMap(secondKeys, secondValues);

        Assertions.assertSame(firstKeys.get(0), secondKeys.get(0));
        Assertions.assertSame(firstKeys.get(1), secondKeys.get(1));
        Assertions.assertSame(firstValues.get(0), secondValues.get(0));
        Assertions.assertSame(firstValues.get(1), secondValues.get(1));
        Assertions.assertEquals(Arrays.asList(3, 4), getInts(secondKeys));
        Assertions.assertEquals(Arrays.asList(30L, 40L), getLongs(secondValues));
    }

    @Test
    public void testReuseProjectedStructFieldsAcrossRows() {
        PaimonColumnValue structValue = createStructValue();
        List<Integer> projectedFields = Arrays.asList(0, 2);
        List<ColumnValue> firstValues = new ArrayList<>();
        structValue.unpackStruct(projectedFields, firstValues);

        structValue.setOffsetRow(createStructRow(20, "y", 200L));
        List<ColumnValue> secondValues = new ArrayList<>();
        structValue.unpackStruct(projectedFields, secondValues);

        Assertions.assertSame(firstValues.get(0), secondValues.get(0));
        Assertions.assertSame(firstValues.get(1), secondValues.get(1));
        Assertions.assertEquals(20, secondValues.get(0).getInt());
        Assertions.assertEquals(200L, secondValues.get(1).getLong());
    }

    @Test
    public void testReuseNestedArrayElementsAcrossRows() {
        ArrayType paimonNestedArrayType = new ArrayType(new ArrayType(new IntType()));
        ColumnType dorisNestedArrayType = ColumnType.parseType("a", "array<array<int>>");
        PaimonColumnValue arrayValue = new PaimonColumnValue(
                GenericRow.of(new GenericArray(new Object[] {new GenericArray(new int[] {1, 2})})), 0,
                dorisNestedArrayType, paimonNestedArrayType, "UTC");

        List<ColumnValue> firstOuterValues = new ArrayList<>();
        arrayValue.unpackArray(firstOuterValues);
        List<ColumnValue> firstInnerValues = new ArrayList<>();
        firstOuterValues.get(0).unpackArray(firstInnerValues);

        arrayValue.setOffsetRow(
                GenericRow.of(new GenericArray(new Object[] {new GenericArray(new int[] {3, 4})})));
        List<ColumnValue> secondOuterValues = new ArrayList<>();
        arrayValue.unpackArray(secondOuterValues);
        List<ColumnValue> secondInnerValues = new ArrayList<>();
        secondOuterValues.get(0).unpackArray(secondInnerValues);

        Assertions.assertSame(firstOuterValues.get(0), secondOuterValues.get(0));
        Assertions.assertSame(firstInnerValues.get(0), secondInnerValues.get(0));
        Assertions.assertSame(firstInnerValues.get(1), secondInnerValues.get(1));
        Assertions.assertEquals(Arrays.asList(3, 4), getInts(secondInnerValues));
    }

    @Test
    public void testNestedArrayCacheRetainsOnlyCurrentShape() throws Exception {
        int outerSize = 4;
        int innerSize = 32;
        ArrayType paimonNestedArrayType = new ArrayType(new ArrayType(new IntType()));
        ColumnType dorisNestedArrayType = ColumnType.parseType("a", "array<array<int>>");
        PaimonColumnValue arrayValue = new PaimonColumnValue(
                nestedArrayRow(outerSize, innerSize, 0, -1), 0,
                dorisNestedArrayType, paimonNestedArrayType, "UTC");

        consumeNestedArray(arrayValue);
        Assertions.assertEquals(outerSize + innerSize, retainedCachedValues(arrayValue));

        // Moving the large child to position 1 makes position 0 a smaller, non-null array.
        arrayValue.setOffsetRow(nestedArrayRow(outerSize, innerSize, 1, -1));
        consumeNestedArray(arrayValue);
        Assertions.assertEquals(outerSize + innerSize, retainedCachedValues(arrayValue));

        // Moving it again makes position 1 null, which must release that position's descendants.
        arrayValue.setOffsetRow(nestedArrayRow(outerSize, innerSize, 2, 1));
        consumeNestedArray(arrayValue);
        Assertions.assertEquals(outerSize + innerSize, retainedCachedValues(arrayValue));
    }

    @Test
    public void testNanosecondPrecisionInNestedOutputLeaves() {
        for (int precision : new int[] {7, 8}) {
            TimestampType timestampType = new TimestampType(precision);
            RowType current = RowType.of(new DataType[] {
                    new ArrayType(timestampType), new MapType(new IntType(), timestampType),
                    RowType.of(new DataType[] {timestampType}, new String[] {"ts"})},
                    new String[] {"array", "map", "nested"});
            ColumnType output = ColumnType.parseType("root", "struct<array:array<timestamp_ns>,"
                    + "map:map<int,timestamp_ns>,nested:struct<ts:timestamp_ns>>");
            PaimonJniScanner.resetTimestampPrecision(output, current);
            LocalDateTime value = LocalDateTime.of(2025, 1, 1, 0, 0, 1, 123456789);
            Timestamp timestamp = Timestamp.fromLocalDateTime(value);
            GenericRow row = GenericRow.of(new GenericArray(new Object[] {timestamp}),
                    new GenericMap(Collections.singletonMap(7, timestamp)), GenericRow.of(timestamp));
            PaimonColumnValue root = new PaimonColumnValue(GenericRow.of(row), 0, output,
                    PaimonJniScanner.createSafeTimestampReadType(current), "UTC");
            List<ColumnValue> fields = new ArrayList<>();
            root.unpackStruct(Arrays.asList(0, 1, 2), fields);
            List<ColumnValue> array = new ArrayList<>();
            fields.get(0).unpackArray(array);
            List<ColumnValue> keys = new ArrayList<>();
            List<ColumnValue> values = new ArrayList<>();
            fields.get(1).unpackMap(keys, values);
            List<ColumnValue> nested = new ArrayList<>();
            fields.get(2).unpackStruct(Collections.singletonList(0), nested);
            LocalDateTime expected = value.withNano(precision == 7 ? 123456700 : 123456780);
            Assertions.assertEquals(expected, array.get(0).getDateTime());
            Assertions.assertEquals(7, keys.get(0).getInt());
            Assertions.assertEquals(expected, values.get(0).getDateTime());
            Assertions.assertEquals(expected, nested.get(0).getDateTime());
        }
    }

    @Test
    public void testAlignedTimestampReusesOriginalValue() {
        for (int precision : new int[] {0, 4, 6, 9}) {
            int nano = precision == 0 ? 0 : 123_400_000;
            Timestamp timestamp = Timestamp.fromLocalDateTime(
                    LocalDateTime.of(1969, 12, 31, 23, 59, 59, nano));
            for (DataType type : new DataType[] {new TimestampType(9), new LocalZonedTimestampType(9)}) {
                PaimonColumnValue value = new PaimonColumnValue(GenericRow.of(timestamp), 0,
                        ColumnType.parseType("t", "datetimev2(" + precision + ")"), type, "UTC");
                Assertions.assertSame(timestamp, value.truncateTimestampPrecision(timestamp));
            }
        }
    }

    @Test
    public void testTimestampConversionsPreserveBoundaryValues() {
        Timestamp timestamp = Timestamp.fromEpochMillis(-1, 999_999);
        ColumnType dorisTimestampType = ColumnType.parseType("t", "datetimev2(9)");

        PaimonColumnValue timestampValue = new PaimonColumnValue(
                GenericRow.of(timestamp), 0, dorisTimestampType, new TimestampType(9), "UTC");
        Assertions.assertEquals(
                LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_999),
                timestampValue.getDateTime());
        Assertions.assertEquals(
                LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_999),
                timestampValue.getTimeStampTz());

        PaimonColumnValue secondsPrecisionValue = new PaimonColumnValue(
                GenericRow.of(Timestamp.fromEpochMillis(1_735_689_601_600L)), 0,
                ColumnType.parseType("t", "datetimev2(0)"), new TimestampType(0), "UTC");
        Assertions.assertEquals(
                LocalDateTime.of(2025, 1, 1, 0, 0, 1), secondsPrecisionValue.getDateTime());

        PaimonColumnValue leadingZeroValue = new PaimonColumnValue(
                GenericRow.of(Timestamp.fromLocalDateTime(
                        LocalDateTime.of(2025, 1, 1, 0, 0, 1, 1_000))), 0,
                ColumnType.parseType("t", "datetimev2(4)"), new TimestampType(6), "UTC");
        Assertions.assertEquals(
                LocalDateTime.of(2025, 1, 1, 0, 0, 1), leadingZeroValue.getDateTime());

        PaimonColumnValue preEpochValue = new PaimonColumnValue(
                GenericRow.of(Timestamp.fromLocalDateTime(
                        LocalDateTime.of(1969, 12, 31, 23, 59, 59, 600_000_000))), 0,
                ColumnType.parseType("t", "datetimev2(0)"), new TimestampType(6), "UTC");
        Assertions.assertEquals(
                LocalDateTime.of(1969, 12, 31, 23, 59, 59), preEpochValue.getDateTime());

        PaimonColumnValue localZonedValue = new PaimonColumnValue(
                GenericRow.of(Timestamp.fromInstant(Instant.parse("2024-03-10T10:30:00.123456789Z"))), 0,
                dorisTimestampType, new LocalZonedTimestampType(9), "America/Los_Angeles");
        Assertions.assertEquals(
                LocalDateTime.of(2024, 3, 10, 3, 30, 0, 123_456_789),
                localZonedValue.getDateTime());

        PaimonColumnValue narrowedLocalZonedValue = new PaimonColumnValue(
                GenericRow.of(Timestamp.fromInstant(Instant.parse("2024-03-10T10:30:00.123456789Z"))), 0,
                ColumnType.parseType("t", "datetimev2(0)"), new LocalZonedTimestampType(9),
                "America/Los_Angeles");
        Assertions.assertEquals(
                LocalDateTime.of(2024, 3, 10, 3, 30),
                narrowedLocalZonedValue.getDateTime());
        Assertions.assertEquals(
                LocalDateTime.of(2024, 3, 10, 10, 30),
                narrowedLocalZonedValue.getTimeStampTz());

        localZonedValue.setTimeZone("Asia/Shanghai");
        Assertions.assertEquals(
                LocalDateTime.of(2024, 3, 10, 18, 30, 0, 123_456_789),
                localZonedValue.getDateTime());

        localZonedValue.setTimeZone("CST");
        Assertions.assertEquals(
                LocalDateTime.of(2024, 3, 10, 18, 30, 0, 123_456_789),
                localZonedValue.getDateTime());
    }

    @Test
    public void testDecimalUsesPaimonScaleWhenSchemaEvolves() {
        DataGetters record = (DataGetters) Proxy.newProxyInstance(
                DataGetters.class.getClassLoader(), new Class<?>[] {DataGetters.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getDecimal")) {
                        long unscaled = (int) args[2] == 2 ? 120 : 1234;
                        return Decimal.fromUnscaledLong(unscaled, (int) args[1], (int) args[2]);
                    }
                    if (method.getReturnType() == boolean.class) {
                        return false;
                    }
                    if (method.getReturnType() == byte.class || method.getReturnType() == short.class
                            || method.getReturnType() == int.class || method.getReturnType() == long.class) {
                        return 0;
                    }
                    if (method.getReturnType() == float.class || method.getReturnType() == double.class) {
                        return 0.0;
                    }
                    return null;
                });
        PaimonColumnValue value = new PaimonColumnValue(
                record, 0, ColumnType.parseType("d", "decimal(6,3)"), new DecimalType(5, 2), "UTC");

        Assertions.assertEquals(new BigDecimal("1.20"), value.getDecimal());

        PaimonColumnValue currentSchemaValue = new PaimonColumnValue(
                record, 0, ColumnType.parseType("d", "decimal(6,3)"), new DecimalType(6, 3), "UTC");
        Assertions.assertEquals(new BigDecimal("1.234"), currentSchemaValue.getDecimal());
    }

    private InternalRow nestedArrayRow(int outerSize, int innerSize, int populatedIndex, int nullIndex) {
        Object[] outerValues = new Object[outerSize];
        for (int i = 0; i < outerSize; i++) {
            if (i == nullIndex) {
                outerValues[i] = null;
            } else if (i == populatedIndex) {
                outerValues[i] = new GenericArray(new int[innerSize]);
            } else {
                outerValues[i] = new GenericArray(new int[0]);
            }
        }
        return GenericRow.of(new GenericArray(outerValues));
    }

    private void consumeNestedArray(PaimonColumnValue arrayValue) {
        List<ColumnValue> outerValues = new ArrayList<>();
        arrayValue.unpackArray(outerValues);
        for (ColumnValue outerValue : outerValues) {
            if (!outerValue.isNull()) {
                outerValue.unpackArray(new ArrayList<>());
            }
        }
    }

    private int retainedCachedValues(PaimonColumnValue value) throws Exception {
        int retained = 0;
        for (String fieldName : Arrays.asList("arrayValues", "mapKeys", "mapValues", "structValues")) {
            Field field = PaimonColumnValue.class.getDeclaredField(fieldName);
            field.setAccessible(true);
            List<?> children = (List<?>) field.get(value);
            if (children == null) {
                continue;
            }
            for (Object child : children) {
                if (child != null) {
                    retained++;
                    retained += retainedCachedValues((PaimonColumnValue) child);
                }
            }
        }
        return retained;
    }

    private PaimonColumnValue createStructValue() {
        return new PaimonColumnValue(createStructRow(10, "x", 100L), 0,
                dorisStructType, paimonStructType, "UTC");
    }

    private InternalRow createStructRow(int intValue, String stringValue, long longValue) {
        GenericRow nestedRow = GenericRow.of(intValue, BinaryString.fromString(stringValue), longValue);
        RowType outerType = RowType.of(new DataType[] {paimonStructType}, new String[] {"s"});
        return new InternalRowSerializer(outerType).toBinaryRow(GenericRow.of(nestedRow));
    }

    private List<Integer> getInts(List<ColumnValue> values) {
        List<Integer> result = new ArrayList<>();
        for (ColumnValue value : values) {
            result.add(value.getInt());
        }
        return result;
    }

    private List<Long> getLongs(List<ColumnValue> values) {
        List<Long> result = new ArrayList<>();
        for (ColumnValue value : values) {
            result.add(value.getLong());
        }
        return result;
    }

    private Map<Integer, Long> linkedMap(int key1, long value1, int key2, long value2) {
        Map<Integer, Long> result = new LinkedHashMap<>();
        result.put(key1, value1);
        result.put(key2, value2);
        return result;
    }

    @Test
    public void testJniUtcYearBounds() {
        org.apache.doris.jni.spi.utils.OffHeap.setTesting();
        org.apache.doris.jni.spi.vec.ColumnType columnType =
                org.apache.doris.jni.spi.vec.ColumnType.parseType("ts", "timestamptz(6)");
        for (String text : new String[] {"0000-12-31T23:59:59Z", "+10000-01-01T00:00:00Z"}) {
            java.time.Instant instant = java.time.Instant.parse(text);
            PaimonColumnValue value = new PaimonColumnValue(GenericRow.of(Timestamp.fromInstant(instant)),
                    0, columnType, new LocalZonedTimestampType(6), "America/Los_Angeles");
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

}
