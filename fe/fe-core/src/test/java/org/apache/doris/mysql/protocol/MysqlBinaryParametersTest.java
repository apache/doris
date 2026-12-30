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

package org.apache.doris.mysql.protocol;

import org.apache.doris.catalog.MysqlColType;
import org.apache.doris.common.Config;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.FloatLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.Set;

/**
 * What a parameter of a COM_STMT_EXECUTE becomes, for every type that a client can send. The bytes are written down
 * from the MySQL protocol; numbers are little-endian.
 */
public class MysqlBinaryParametersTest {
    private static final MysqlColType[] STRING_TYPES = {MysqlColType.MYSQL_TYPE_STRING,
            MysqlColType.MYSQL_TYPE_VARSTRING, MysqlColType.MYSQL_TYPE_VARCHAR};
    private static final MysqlColType[] BLOB_TYPES = {MysqlColType.MYSQL_TYPE_TINY_BLOB,
            MysqlColType.MYSQL_TYPE_MEDIUM_BLOB, MysqlColType.MYSQL_TYPE_LONG_BLOB, MysqlColType.MYSQL_TYPE_BLOB};
    private static final MysqlColType[] DECIMAL_TYPES = {MysqlColType.MYSQL_TYPE_DECIMAL,
            MysqlColType.MYSQL_TYPE_NEWDECIMAL};
    private static final MysqlColType[] DATETIME_TYPES = {MysqlColType.MYSQL_TYPE_DATETIME,
            MysqlColType.MYSQL_TYPE_TIMESTAMP, MysqlColType.MYSQL_TYPE_TIMESTAMP2};
    private static final MysqlColType[] TIME_TYPES = {MysqlColType.MYSQL_TYPE_TIME, MysqlColType.MYSQL_TYPE_TIME2};
    private static final int NEXT_PARAMETER = 42;

    private final boolean dateConversion = Config.enable_date_conversion;
    private final boolean decimalConversion = Config.enable_decimal_conversion;

    @AfterEach
    public void restoreConfig() {
        Config.enable_date_conversion = dateConversion;
        Config.enable_decimal_conversion = decimalConversion;
    }

    @Test
    public void testIntegers() {
        MysqlColType type = MysqlColType.MYSQL_TYPE_TINY;
        Assertions.assertEquals(new TinyIntLiteral((byte) 127), read(type, false, 0x7f));
        Assertions.assertEquals(new TinyIntLiteral((byte) -128), read(type, false, 0x80));
        Assertions.assertEquals(new SmallIntLiteral((short) 128), read(type, true, 0x80));
        Assertions.assertEquals(new SmallIntLiteral((short) 255), read(type, true, 0xff));

        type = MysqlColType.MYSQL_TYPE_SHORT;
        Assertions.assertEquals(new SmallIntLiteral((short) 0x1234), read(type, false, 0x34, 0x12));
        Assertions.assertEquals(new SmallIntLiteral((short) -32768), read(type, false, 0, 0x80));
        Assertions.assertEquals(new IntegerLiteral(32768), read(type, true, 0, 0x80));
        Assertions.assertEquals(new IntegerLiteral(65535), read(type, true, 0xff, 0xff));

        type = MysqlColType.MYSQL_TYPE_LONG;
        Assertions.assertEquals(new IntegerLiteral(0x12345678), read(type, false, 0x78, 0x56, 0x34, 0x12));
        Assertions.assertEquals(new IntegerLiteral(-2147483648), read(type, false, 0, 0, 0, 0x80));
        Assertions.assertEquals(new BigIntLiteral(2147483648L), read(type, true, 0, 0, 0, 0x80));
        Assertions.assertEquals(new BigIntLiteral(4294967295L), read(type, true, 0xff, 0xff, 0xff, 0xff));

        type = MysqlColType.MYSQL_TYPE_LONGLONG;
        Assertions.assertEquals(new BigIntLiteral(0x123456789abcdef0L),
                read(type, false, 0xf0, 0xde, 0xbc, 0x9a, 0x78, 0x56, 0x34, 0x12));
        Assertions.assertEquals(new BigIntLiteral(-9223372036854775808L), read(type, false, 0, 0, 0, 0, 0, 0, 0, 0x80));
        Assertions.assertEquals(new LargeIntLiteral(new BigInteger("9223372036854775808")),
                read(type, true, 0, 0, 0, 0, 0, 0, 0, 0x80));
        Assertions.assertEquals(new LargeIntLiteral(new BigInteger("18446744073709551615")),
                read(type, true, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff));
    }

    @Test
    public void testFloatingPointNumbers() {
        MysqlColType type = MysqlColType.MYSQL_TYPE_FLOAT;
        Assertions.assertEquals(new FloatLiteral(1.5f), read(type, false, 0, 0, 0xc0, 0x3f));
        Assertions.assertEquals(new FloatLiteral(-Float.MAX_VALUE), read(type, false, 0xff, 0xff, 0x7f, 0xff));

        type = MysqlColType.MYSQL_TYPE_DOUBLE;
        Assertions.assertEquals(new DoubleLiteral(1.5), read(type, false, 0, 0, 0, 0, 0, 0, 0xf8, 0x3f));
        Assertions.assertEquals(new DoubleLiteral(-Double.MAX_VALUE),
                read(type, false, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xef, 0xff));
    }

    @Test
    public void testDecimals() {
        for (MysqlColType type : DECIMAL_TYPES) {
            // The text keeps its trailing zeros, which are part of the scale.
            Config.enable_decimal_conversion = true;
            assertLiteral(DecimalV3Literal.class, DecimalV3Type.createDecimalV3Type(4, 2), "12.30",
                    read(type, false, 5, '1', '2', '.', '3', '0'));
            assertLiteral(DecimalV3Literal.class, DecimalV3Type.createDecimalV3Type(1, 0), "-7",
                    read(type, false, 2, '-', '7'));
            Config.enable_decimal_conversion = false;
            assertLiteral(DecimalLiteral.class, DecimalV2Type.createDecimalV2Type(4, 2), "12.30",
                    read(type, false, 5, '1', '2', '.', '3', '0'));

            for (String text : new String[] {"", "1,5", "abc"}) {
                byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
                ByteBuffer data = ByteBuffer.allocate(1 + bytes.length).put((byte) bytes.length).put(bytes).flip();
                AnalysisException e = Assertions.assertThrows(AnalysisException.class, () -> read(type, data));
                Assertions.assertEquals("Invalid decimal literal", e.getMessage());
            }
        }
    }

    @Test
    public void testBinaryDateKeepsParameterBoundaries() {
        for (boolean convert : new boolean[] {false, true}) {
            Config.enable_date_conversion = convert;
            // The first four payload bytes encode 2024-02-29 in little-endian order.
            for (byte[] payload : new byte[][] {
                    {},
                    {(byte) 0xe8, 7, 2, 29},
                    {(byte) 0xe8, 7, 2, 29, 12, 34, 56},
                    {(byte) 0xe8, 7, 2, 29, 12, 34, 56, 1, 0, 0, 0}}) {
                int len = payload.length;
                ByteBuffer data = ByteBuffer.allocate(1 + len + Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
                data.put((byte) len).put(payload).putInt(42).flip();
                Literal date = read(MysqlColType.MYSQL_TYPE_DATE, data);
                Assertions.assertEquals(convert ? DateV2Literal.class : DateLiteral.class, date.getClass());
                Assertions.assertEquals(len == 0 ? "0000-01-01" : "2024-02-29", date.getStringValue());
                Assertions.assertEquals(1 + len, data.position());
                Assertions.assertEquals(42, read(MysqlColType.MYSQL_TYPE_LONG, data).getValue());
                Assertions.assertFalse(data.hasRemaining());
            }
        }
    }

    @Test
    public void testBinaryDateRejectsInvalidFraming() {
        Assertions.assertThrows(AnalysisException.class,
                () -> read(MysqlColType.MYSQL_TYPE_DATE, ByteBuffer.allocate(0)));
        for (int len : new int[] {1, 3, 5, 6, 8, 10, 12, 252, 253, 254, 255}) {
            ByteBuffer data = ByteBuffer.allocate(16).put(0, (byte) len);
            Assertions.assertThrows(AnalysisException.class,
                    () -> read(MysqlColType.MYSQL_TYPE_DATE, data), "length=" + len);
            Assertions.assertEquals(1, data.position());
        }
        for (int len : new int[] {4, 7, 11}) {
            for (int available = 0; available < len; available++) {
                ByteBuffer data = ByteBuffer.allocate(1 + available).put(0, (byte) len);
                Assertions.assertThrows(AnalysisException.class, () -> read(MysqlColType.MYSQL_TYPE_DATE, data));
                Assertions.assertEquals(1, data.position());
            }
        }
    }

    @Test
    public void testDateTimes() {
        for (MysqlColType type : DATETIME_TYPES) {
            // The length says how much of it the client sent: nothing, the date, the time too, microseconds too.
            Config.enable_date_conversion = true;
            assertLiteral(DateTimeV2Literal.class, DateTimeV2Type.SYSTEM_DEFAULT, "0000-01-01 00:00:00",
                    read(type, false, 0));
            assertLiteral(DateTimeV2Literal.class, DateTimeV2Type.MAX, "2024-02-29 00:00:00.000000",
                    read(type, false, 4, 0xe8, 7, 2, 29));
            assertLiteral(DateTimeV2Literal.class, DateTimeV2Type.MAX, "2024-02-29 12:34:56.000000",
                    read(type, false, 7, 0xe8, 7, 2, 29, 12, 34, 56));
            assertLiteral(DateTimeV2Literal.class, DateTimeV2Type.MAX, "3022-01-02 03:04:05.123456",
                    read(type, false, 11, 0xce, 0x0b, 1, 2, 3, 4, 5, 0x40, 0xe2, 1, 0));

            Config.enable_date_conversion = false;
            assertLiteral(DateTimeLiteral.class, DateTimeType.INSTANCE, "0000-01-01 00:00:00", read(type, false, 0));
            assertLiteral(DateTimeLiteral.class, DateTimeType.INSTANCE, "2024-02-29 00:00:00",
                    read(type, false, 4, 0xe8, 7, 2, 29));
            assertLiteral(DateTimeLiteral.class, DateTimeType.INSTANCE, "2024-02-29 12:34:56",
                    read(type, false, 7, 0xe8, 7, 2, 29, 12, 34, 56));
            assertLiteral(DateTimeLiteral.class, DateTimeType.INSTANCE, "3022-01-02 03:04:05",
                    read(type, false, 11, 0xce, 0x0b, 1, 2, 3, 4, 5, 0x40, 0xe2, 1, 0));
        }
    }

    @Test
    public void testZeroDatesThatAreSpelledOut() {
        // MySQL leaves the length of a zero date at 0. A client may also send the zeros.
        for (boolean convert : new boolean[] {false, true}) {
            Config.enable_date_conversion = convert;
            Assertions.assertEquals("0000-00-00",
                    read(MysqlColType.MYSQL_TYPE_DATE, false, 4, 0, 0, 0, 0).getStringValue());
            for (MysqlColType type : DATETIME_TYPES) {
                Assertions.assertEquals(convert ? "0000-00-00 00:00:00.000000" : "0000-00-00 00:00:00",
                        read(type, false, 4, 0, 0, 0, 0).getStringValue());
            }
        }
    }

    @Test
    public void testFromMysqlBinaryTimeParameter() throws AnalysisException {
        // Protocol::MYSQL_TYPE_TIME, 12 bytes: is_negative, days, hours, minutes, seconds, microseconds
        ByteBuffer data = ByteBuffer.allocate(13).order(ByteOrder.LITTLE_ENDIAN);
        data.put((byte) 12).put((byte) 0).putInt(0).put((byte) 12).put((byte) 34).put((byte) 56).putInt(123456).flip();
        Literal literal = read(MysqlColType.MYSQL_TYPE_TIME, data);
        TimeV2Literal time = Assertions.assertInstanceOf(TimeV2Literal.class, literal);
        Assertions.assertEquals("12:34:56.123456", time.getStringValue());

        // 8 bytes: no microseconds; negative, and the days fold into the hours
        data = ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN);
        data.put((byte) 8).put((byte) 1).putInt(1).put((byte) 1).put((byte) 2).put((byte) 3).flip();
        time = (TimeV2Literal) read(MysqlColType.MYSQL_TYPE_TIME2, data);
        Assertions.assertEquals("-25:02:03.000000", time.getStringValue());

        // 0 bytes: 00:00:00
        data = ByteBuffer.allocate(1).order(ByteOrder.LITTLE_ENDIAN);
        data.put((byte) 0).flip();
        time = (TimeV2Literal) read(MysqlColType.MYSQL_TYPE_TIME, data);
        Assertions.assertEquals("00:00:00.000000", time.getStringValue());
    }

    @Test
    public void testBinaryTimeRejectsInvalidFraming() {
        for (MysqlColType type : TIME_TYPES) {
            Assertions.assertThrows(AnalysisException.class, () -> read(type, ByteBuffer.allocate(0)));
            for (int len : new int[] {1, 7, 9, 11, 13, 252, 253, 254, 255}) {
                ByteBuffer data = ByteBuffer.allocate(17).order(ByteOrder.LITTLE_ENDIAN);
                data.put((byte) len).position(17);
                data.flip();
                Assertions.assertThrows(AnalysisException.class, () -> read(type, data), "length=" + len);
                Assertions.assertEquals(1, data.position(), "invalid length must not consume parameter data");
            }
            for (int len : new int[] {8, 12}) {
                for (int available = 0; available < len; available++) {
                    ByteBuffer data = ByteBuffer.allocate(available + 1).order(ByteOrder.LITTLE_ENDIAN);
                    data.put((byte) len).position(available + 1);
                    data.flip();
                    Assertions.assertThrows(AnalysisException.class, () -> read(type, data));
                }
            }
        }
    }

    @Test
    public void testBinaryTimeKeepsParameterBoundaries() {
        // The malformed first value used to read the second TIME's length as days=8.
        ByteBuffer malformed = ByteBuffer.wrap(new byte[] {1, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0})
                .order(ByteOrder.LITTLE_ENDIAN);
        Assertions.assertThrows(AnalysisException.class, () -> read(MysqlColType.MYSQL_TYPE_TIME, malformed));
        Assertions.assertEquals(1, malformed.position());

        ByteBuffer valid = ByteBuffer.allocate(13).order(ByteOrder.LITTLE_ENDIAN);
        valid.put((byte) 8).put((byte) 0).putInt(0).put((byte) 12).put((byte) 34).put((byte) 56)
                .putInt(7654321).flip();
        Assertions.assertEquals("12:34:56.000000", read(MysqlColType.MYSQL_TYPE_TIME, valid).getStringValue());
        Assertions.assertEquals(7654321, read(MysqlColType.MYSQL_TYPE_LONG, valid).getValue());
        Assertions.assertFalse(valid.hasRemaining());
    }

    @Test
    public void testBinaryTimeRejectsOutOfRangeDurations() {
        for (MysqlColType type : TIME_TYPES) {
            for (int days : new int[] {35, 0x20000000, 0x80000000, 0xffffffff}) {
                ByteBuffer data = binaryTime(0, days, 0, 0, 0, 0);
                Assertions.assertThrows(AnalysisException.class, () -> read(type, data));
            }
            Assertions.assertThrows(AnalysisException.class, () -> read(type, binaryTime(0, 34, 23, 0, 0, 0)));
            Assertions.assertThrows(AnalysisException.class, () -> read(type, binaryTime(0, 0, 0, 0, 0, 1000000)));
            for (int sign : new int[] {2, 255}) {
                Assertions.assertThrows(AnalysisException.class, () -> read(type, binaryTime(sign, 0, 0, 0, 0, 0)));
            }
        }
    }

    @Test
    public void testBinaryTimeAcceptsMaximumDuration() {
        for (MysqlColType type : TIME_TYPES) {
            Assertions.assertEquals("838:59:59.999999",
                    read(type, binaryTime(0, 34, 22, 59, 59, 999999)).getStringValue());
            Assertions.assertEquals("-838:59:59.999999",
                    read(type, binaryTime(1, 34, 22, 59, 59, 999999)).getStringValue());
        }
    }

    @Test
    public void testStringWireTypesPreserveInvalidUtf8() {
        byte[] allBytes = new byte[256];
        for (int i = 0; i < allBytes.length; i++) {
            allBytes[i] = (byte) i;
        }
        byte[][] values = {allBytes, {0, (byte) 0x80, (byte) 0xff, 65, 0, (byte) 0xc3, 40},
                {(byte) 0xc3}, {(byte) 0xc0, (byte) 0x80}, {(byte) 0xed, (byte) 0xa0, (byte) 0x80},
                {(byte) 0xf4, (byte) 0x90, (byte) 0x80, (byte) 0x80}};
        for (MysqlColType type : STRING_TYPES) {
            for (byte[] bytes : values) {
                Literal literal = bind(type, bytes);
                Assertions.assertEquals(new VarBinaryLiteral(bytes), literal);
                Assertions.assertArrayEquals(bytes,
                        ((org.apache.doris.analysis.VarBinaryLiteral) literal.toLegacyLiteral()).getValue());
            }
        }
    }

    @Test
    public void testValidUtf8RetainsTextTypesAndBytes() {
        // A real U+FFFD is valid text; it must not be mistaken for a decoding replacement.
        for (String text : new String[] {"", "ASCII", "中文", "emoji: 🙂", "a\0b", "�"}) {
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            for (MysqlColType type : STRING_TYPES) {
                Literal literal = bind(type, bytes);
                Assertions.assertEquals(type == MysqlColType.MYSQL_TYPE_VARCHAR
                        ? new VarcharLiteral(text) : new StringLiteral(text), literal);
                Assertions.assertEquals(type == MysqlColType.MYSQL_TYPE_VARCHAR
                        ? VarcharLiteral.class : StringLiteral.class, literal.getClass());
                Assertions.assertArrayEquals(bytes, ((String) literal.getValue()).getBytes(StandardCharsets.UTF_8));
            }
        }
    }

    @Test
    public void testBlobRemainsBinaryForValidUtf8() {
        for (MysqlColType type : BLOB_TYPES) {
            Assertions.assertEquals(new VarBinaryLiteral("中文".getBytes(StandardCharsets.UTF_8)),
                    bind(type, "中文".getBytes(StandardCharsets.UTF_8)));
        }
    }

    @Test
    public void testLengthPrefixes() {
        // 252, 253 and 254 announce a length of two, three and eight bytes; any other first byte is the length itself.
        for (int[] value : new int[][] {{4, 'a', 'b', 'c', 'd'}, {252, 4, 0, 'a', 'b', 'c', 'd'},
                {253, 4, 0, 0, 'a', 'b', 'c', 'd'}, {254, 4, 0, 0, 0, 0, 0, 0, 0, 'a', 'b', 'c', 'd'}}) {
            for (MysqlColType type : STRING_TYPES) {
                Assertions.assertEquals("abcd", read(type, false, value).getStringValue(), "prefix " + value[0]);
            }
        }
        // Around the lengths where a client switches from one form to the next.
        for (int length : new int[] {250, 251, 65535, 65536}) {
            Assertions.assertEquals(new StringLiteral("x".repeat(length)),
                    bind(MysqlColType.MYSQL_TYPE_STRING, "x".repeat(length).getBytes(StandardCharsets.US_ASCII)));
        }
    }

    @Test
    public void testStringsOfABrokenPacket() {
        // A string that ends early is as long as what is there.
        ByteBuffer cut = ByteBuffer.wrap(new byte[] {5, 'a', 'b'});
        Assertions.assertEquals(new StringLiteral("ab"), read(MysqlColType.MYSQL_TYPE_STRING, cut));
        Assertions.assertFalse(cut.hasRemaining());
        Assertions.assertEquals(new StringLiteral(""), read(MysqlColType.MYSQL_TYPE_STRING, ByteBuffer.allocate(0)));
        // A length that is not all there, or 255, which starts none, counts as zero. Only the first byte is read.
        for (byte[] bytes : new byte[][] {{(byte) 252, 1}, {(byte) 253, 1, 0}, {(byte) 254, 1, 0, 0, 0, 0, 0, 0},
                {(byte) 255, 1}}) {
            ByteBuffer data = ByteBuffer.wrap(bytes);
            Assertions.assertEquals(new StringLiteral(""), read(MysqlColType.MYSQL_TYPE_STRING, data));
            Assertions.assertEquals(1, data.position());
        }
    }

    @Test
    public void testUnsupportedTypes() {
        EnumSet<MysqlColType> supported = EnumSet.of(MysqlColType.MYSQL_TYPE_TINY, MysqlColType.MYSQL_TYPE_SHORT,
                MysqlColType.MYSQL_TYPE_LONG, MysqlColType.MYSQL_TYPE_LONGLONG, MysqlColType.MYSQL_TYPE_FLOAT,
                MysqlColType.MYSQL_TYPE_DOUBLE, MysqlColType.MYSQL_TYPE_DATE);
        for (MysqlColType[] types : new MysqlColType[][] {STRING_TYPES, BLOB_TYPES, DECIMAL_TYPES, DATETIME_TYPES,
                TIME_TYPES}) {
            supported.addAll(Set.of(types));
        }
        for (MysqlColType type : EnumSet.complementOf(supported)) {
            AnalysisException e = Assertions.assertThrows(AnalysisException.class, () -> read(type, false, 0));
            Assertions.assertEquals("Unsupported MySQL type: " + type, e.getMessage());
        }
    }

    // Reads a parameter with these bytes, which another parameter follows, and checks that it read all of them and
    // nothing else.
    private static Literal read(MysqlColType type, boolean isUnsigned, int... bytes) {
        ByteBuffer packet = ByteBuffer.allocate(bytes.length + 1).order(ByteOrder.LITTLE_ENDIAN);
        for (int b : bytes) {
            packet.put((byte) b);
        }
        packet.put((byte) NEXT_PARAMETER).flip();
        Literal literal = MysqlBinaryParameters.getLiteralByMysqlType(type, isUnsigned, packet);
        Assertions.assertEquals(1, packet.remaining());
        Assertions.assertEquals(NEXT_PARAMETER, packet.get());
        return literal;
    }

    private static Literal read(MysqlColType type, ByteBuffer data) {
        return MysqlBinaryParameters.getLiteralByMysqlType(type, false, data);
    }

    private static Literal bind(MysqlColType type, byte[] bytes) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeLenEncodedBytes(bytes);
        serializer.writeInt1(NEXT_PARAMETER); // The next parameter must not be consumed by UTF-8 validation.
        ByteBuffer packet = serializer.toByteBuffer();
        Literal literal = read(type, packet);
        Assertions.assertEquals(1, packet.remaining());
        Assertions.assertEquals(NEXT_PARAMETER, packet.get());
        return literal;
    }

    private static void assertLiteral(Class<? extends Literal> literalClass, DataType type, String text,
            Literal actual) {
        Assertions.assertEquals(literalClass, actual.getClass());
        Assertions.assertEquals(type, actual.getDataType());
        Assertions.assertEquals(text, actual.getStringValue());
    }

    private static ByteBuffer binaryTime(int sign, int days, int hour, int minute, int second, int microsecond) {
        int len = microsecond == 0 ? 8 : 12;
        ByteBuffer data = ByteBuffer.allocate(len + 1).order(ByteOrder.LITTLE_ENDIAN);
        data.put((byte) len).put((byte) sign).putInt(days).put((byte) hour).put((byte) minute).put((byte) second);
        if (len == 12) {
            data.putInt(microsecond);
        }
        data.flip();
        return data;
    }
}
