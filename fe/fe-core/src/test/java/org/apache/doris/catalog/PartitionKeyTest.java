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

package org.apache.doris.catalog;

import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.NullLiteral;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.TimeStampNsLiteral;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.qe.ConnectContext;

import com.google.gson.JsonParseException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.TimeZone;

public class PartitionKeyTest {

    private static List<Column> allColumns;
    private static Column tinyInt;
    private static Column smallInt;
    private static Column int32;
    private static Column bigInt;
    private static Column largeInt;
    private static Column date;
    private static Column datetime;
    private static Column timestampTz;
    private static Column charString;
    private static Column varchar;
    private static Column bool;
    private static Column uuid;

    private Env env;

    @Test
    public void testNullHashMatchesEqualityAfterReplay() throws Exception {
        NullLiteral declared = NullLiteral.create(ScalarType.createTimeStampTzType(6));
        for (Type type : new Type[] {Type.NULL, Type.INT, Type.TIMESTAMPTZ,
                ScalarType.createTimeStampTzType(0)}) {
            NullLiteral other = NullLiteral.create(type);
            Assertions.assertEquals(declared, other);
            Assertions.assertEquals(declared.hashCode(), other.hashCode());
        }
        PartitionKey key = PartitionKey.createListPartitionKeyWithTypes(
                List.of(new PartitionValue("", true)), List.of(ScalarType.createTimeStampTzType(6)), false);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        key.write(new DataOutputStream(bytes));
        PartitionKey restored = PartitionKey.read(
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals(key, restored);
        Assertions.assertEquals(key.hashCode(), restored.hashCode());
        Assertions.assertTrue(new HashSet<>(List.of(key)).contains(restored));
    }

    @Test
    public void binaryPartitionKeysRetainTrailingZeroBytes() throws AnalysisException {
        PartitionKey first = PartitionKey.createListPartitionKeyWithTypes(
                Arrays.asList(new PartitionValue("0xff")), Arrays.asList(Type.VARBINARY), false);
        PartitionKey second = PartitionKey.createListPartitionKeyWithTypes(
                Arrays.asList(new PartitionValue("0xff00")), Arrays.asList(Type.VARBINARY), false);
        Assertions.assertArrayEquals(new byte[] {(byte) 0xff},
                ((org.apache.doris.analysis.VarBinaryLiteral) first.getKeys().get(0)).getValue());
        // Binary prefixes and their zero-extended values identify different partitions.
        Assertions.assertTrue(first.compareTo(second) < 0);
        Assertions.assertTrue(second.compareTo(first) > 0);
        Assertions.assertThrows(AnalysisException.class, () -> PartitionKey.createListPartitionKeyWithTypes(
                Arrays.asList(new PartitionValue("0xxyz")), Arrays.asList(Type.VARBINARY), false));
    }

    @BeforeAll
    public static void setUp() {
        TimeZone tz = TimeZone.getTimeZone("ETC/GMT-0");
        TimeZone.setDefault(tz);

        tinyInt = new Column("tinyint", PrimitiveType.TINYINT);
        smallInt = new Column("smallint", PrimitiveType.SMALLINT);
        int32 = new Column("int32", PrimitiveType.INT);
        bigInt = new Column("bigint", PrimitiveType.BIGINT);
        largeInt = new Column("largeint", PrimitiveType.LARGEINT);
        date = new Column("date", PrimitiveType.DATE);
        datetime = new Column("datetime", PrimitiveType.DATETIME);
        timestampTz = new Column("timestamptz", ScalarType.createTimeStampTzType(6), true, null, "", "");
        charString = new Column("char", PrimitiveType.CHAR);
        varchar = new Column("varchar", PrimitiveType.VARCHAR);
        bool = new Column("bool", PrimitiveType.BOOLEAN);
        uuid = new Column("uuid", PrimitiveType.UUID);

        allColumns = Arrays.asList(tinyInt, smallInt, int32, bigInt, largeInt, date, datetime);
    }

    @Test
    public void compareTest() throws AnalysisException {
        PartitionKey pk1;
        PartitionKey pk2;

        // case1
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127"), new PartitionValue("32767")),
                                              Arrays.asList(tinyInt, smallInt));
        pk2 = PartitionKey.createInfinityPartitionKey(Arrays.asList(tinyInt, smallInt), true);
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case2
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127")),
                                              Arrays.asList(tinyInt, smallInt));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127"), new PartitionValue("-32768")),
                                              Arrays.asList(tinyInt, smallInt));
        Assertions.assertTrue(pk1.hashCode() == pk2.hashCode());
        Assertions.assertTrue(pk1.equals(pk2) && pk1.compareTo(pk2) == 0);

        // case3
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127")),
                                              Arrays.asList(int32, bigInt));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("128"), new PartitionValue("-32768")),
                                              Arrays.asList(int32, bigInt));
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case4
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127"), new PartitionValue("12345")),
                                              Arrays.asList(largeInt, bigInt));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127"), new PartitionValue("12346")),
                                              Arrays.asList(largeInt, bigInt));
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case5
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("2014-12-12"), new PartitionValue("2014-12-12 10:00:00")),
                                              Arrays.asList(date, datetime));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("2014-12-12"), new PartitionValue("2014-12-12 10:00:01")),
                                              Arrays.asList(date, datetime));
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case6
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("-128")),
                                              Arrays.asList(tinyInt, smallInt));
        pk2 = PartitionKey.createInfinityPartitionKey(Arrays.asList(tinyInt, smallInt), false);
        Assertions.assertTrue(pk1.hashCode() == pk2.hashCode());
        Assertions.assertTrue(pk1.equals(pk2) && pk1.compareTo(pk2) == 0);

        // case7
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127")),
                                              Arrays.asList(tinyInt, smallInt));
        pk2 = PartitionKey.createInfinityPartitionKey(Arrays.asList(tinyInt, smallInt), true);
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case7
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127"), new PartitionValue("32767")),
                                              Arrays.asList(tinyInt, smallInt));
        pk2 = PartitionKey.createInfinityPartitionKey(Arrays.asList(tinyInt, smallInt), true);
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case8
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("127"), new PartitionValue("32767"),
                new PartitionValue("2147483647"), new PartitionValue("9223372036854775807"),
                new PartitionValue("170141183460469231731687303715884105727"),
                new PartitionValue("9999-12-31"), new PartitionValue("9999-12-31 23:59:59")),
                allColumns);
        pk2 = PartitionKey.createInfinityPartitionKey(allColumns, true);
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case9
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("-128"), new PartitionValue("-32768"),
                new PartitionValue("-2147483648"), new PartitionValue("-9223372036854775808"),
                new PartitionValue("-170141183460469231731687303715884105728"),
                new PartitionValue("0000-01-01"), new PartitionValue("0000-01-01 00:00:00")),
                allColumns);
        pk2 = PartitionKey.createInfinityPartitionKey(allColumns, false);
        Assertions.assertTrue(pk1.hashCode() == pk2.hashCode());
        Assertions.assertTrue(pk1.equals(pk2) && pk1.compareTo(pk2) == 0);

        // case10
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("-128"), new PartitionValue("-32768"),
                new PartitionValue("0"), new PartitionValue("-9223372036854775808"),
                new PartitionValue("0"), new PartitionValue("1970-01-01"), new PartitionValue("1970-01-01 00:00:00")),
                allColumns);
        pk2 = PartitionKey.createInfinityPartitionKey(allColumns, false);
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == 1);

        // case11
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("beijing"), new PartitionValue("shanghai")),
                Arrays.asList(charString, varchar));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("beijing"), new PartitionValue("shanghai")),
                Arrays.asList(charString, varchar));
        Assertions.assertTrue(pk1.hashCode() == pk2.hashCode());
        Assertions.assertTrue(pk1.equals(pk2) && pk1.compareTo(pk2) == 0);

        // case12
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("beijing"), new PartitionValue("shanghai")),
                Arrays.asList(charString, varchar));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("shijiazhuang"), new PartitionValue("tianjin")),
                Arrays.asList(charString, varchar));
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case13
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("beijing"), new PartitionValue("shanghai")),
                Arrays.asList(charString, varchar));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("beijing"), new PartitionValue("tianjin")),
                Arrays.asList(charString, varchar));
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == -1);

        // case14
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("true")),
                Arrays.asList(bool));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("false")),
                Arrays.asList(bool));
        Assertions.assertTrue(pk1.hashCode() != pk2.hashCode());
        Assertions.assertTrue(!pk1.equals(pk2) && pk1.compareTo(pk2) == 1);

        // case15
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("true")),
                Arrays.asList(bool));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("true")),
                Arrays.asList(bool));
        Assertions.assertTrue(pk1.hashCode() == pk2.hashCode());
        Assertions.assertTrue(pk1.equals(pk2) && pk1.compareTo(pk2) == 0);

        // case16
        pk1 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("false")),
                Arrays.asList(bool));
        pk2 = PartitionKey.createPartitionKey(Arrays.asList(new PartitionValue("false")),
                Arrays.asList(bool));
        Assertions.assertTrue(pk1.hashCode() == pk2.hashCode());
        Assertions.assertTrue(pk1.equals(pk2) && pk1.compareTo(pk2) == 0);
    }

    @Test
    public void testSerialization() throws Exception {
        FakeEnv fakeEnv = new FakeEnv(); // CHECKSTYLE IGNORE THIS LINE
        FakeEnv.setMetaVersion(FeConstants.meta_version);

        // 1. Write objects to file
        Path dir = Paths.get("./keyRangePartition");
        Files.deleteIfExists(dir);
        Path path = Files.createFile(dir);
        DataOutputStream dos = new DataOutputStream(Files.newOutputStream(path));

        PartitionKey keyEmpty = new PartitionKey();
        keyEmpty.write(dos);

        List<PartitionValue> keys = new ArrayList<PartitionValue>();
        List<Column> columns = new ArrayList<Column>();
        keys.add(new PartitionValue("100"));
        columns.add(new Column("column2", ScalarType.createType(PrimitiveType.TINYINT), true, null, "", ""));
        keys.add(new PartitionValue("101"));
        columns.add(new Column("column3", ScalarType.createType(PrimitiveType.SMALLINT), true, null, "", ""));
        keys.add(new PartitionValue("102"));
        columns.add(new Column("column4", ScalarType.createType(PrimitiveType.INT), true, null, "", ""));
        keys.add(new PartitionValue("103"));
        columns.add(new Column("column5", ScalarType.createType(PrimitiveType.BIGINT), true, null, "", ""));
        keys.add(new PartitionValue("2014-12-26"));
        columns.add(new Column("column10", ScalarType.createType(PrimitiveType.DATE), true, null, "", ""));
        keys.add(new PartitionValue("2014-12-27 11:12:13"));
        columns.add(new Column("column11", ScalarType.createType(PrimitiveType.DATETIME), true, null, "", ""));
        keys.add(new PartitionValue("beijing"));
        columns.add(new Column("column12", ScalarType.createType(PrimitiveType.VARCHAR), true, null, "", ""));
        keys.add(new PartitionValue("shanghai"));
        columns.add(new Column("column13", ScalarType.createType(PrimitiveType.CHAR), true, null, "", ""));
        keys.add(new PartitionValue("true"));
        columns.add(new Column("column14", ScalarType.createType(PrimitiveType.BOOLEAN), true, null, "", ""));
        keys.add(new PartitionValue("false"));
        columns.add(new Column("column15", ScalarType.createType(PrimitiveType.BOOLEAN), true, null, "", ""));

        PartitionKey key = PartitionKey.createPartitionKey(keys, columns);
        key.write(dos);

        keys.clear();
        List<Type> types = new ArrayList<Type>();
        types.add(ScalarType.createType(PrimitiveType.INT));
        PartitionKey defaultKey = PartitionKey.createListPartitionKeyWithTypes(keys, types, false);
        Assertions.assertTrue(defaultKey.isDefaultListPartitionKey());
        defaultKey.write(dos);

        dos.flush();
        dos.close();

        // 2. Read objects from file
        DataInputStream dis = new DataInputStream(Files.newInputStream(path));
        PartitionKey rKeyEmpty = PartitionKey.read(dis);
        Assertions.assertEquals(keyEmpty, rKeyEmpty);

        PartitionKey rKey = PartitionKey.read(dis);
        Assertions.assertEquals(key, rKey);
        Assertions.assertEquals(key, key);
        Assertions.assertNotEquals(key, this);

        PartitionKey rDefaultKey = PartitionKey.read(dis);
        Assertions.assertEquals(defaultKey, rDefaultKey);
        Assertions.assertTrue(rDefaultKey.isDefaultListPartitionKey());

        // 3. delete files
        dis.close();
        Files.deleteIfExists(path);
    }

    @Test
    public void testMaxValueToSql() throws Exception {
        PartitionKey key = PartitionKey.createInfinityPartitionKey(allColumns, true);
        Assertions.assertEquals("(MAXVALUE, MAXVALUE, MAXVALUE, MAXVALUE, MAXVALUE, MAXVALUE, MAXVALUE)", key.toSql());
    }

    @Test
    public void testTimeStampNsMinValue() throws Exception {
        assertTimeStampNsMinValue(
                "1677-09-21 00:12:43.145224192", "1677-09-21 00:12:43.145224193");
    }

    @Test
    public void testTimeStampNsSuccessor() throws Exception {
        Column column = new Column("timestamp_ns", ScalarType.createTimeStampNsType());
        PartitionKey key = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue("1970-01-01 00:00:00.123456789")),
                Arrays.asList(column));

        PartitionKey successor = key.successor();

        Assertions.assertTrue(successor.getKeys().get(0)
                instanceof org.apache.doris.analysis.TimeStampNsLiteral);
        Assertions.assertEquals("1970-01-01 00:00:00.123456790",
                successor.getKeys().get(0).getStringValue());
    }

    @Test
    public void testTimeStampNsMaximumSuccessor() throws Exception {
        Column column = new Column("timestamp_ns", ScalarType.createTimeStampNsType());
        PartitionKey key = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue("2262-04-11 23:47:16.854775807")),
                Arrays.asList(column));

        PartitionKey successor = key.successor();

        Assertions.assertTrue(successor.isMaxValue());
        Assertions.assertEquals("(MAXVALUE)", successor.toSql());
        Assertions.assertTrue(successor.toString().contains("MAXVALUE"));
    }

    @Test
    public void testTimeStampNsSerialization() throws Exception {
        Column column = new Column("timestamp_ns", ScalarType.createTimeStampNsType());
        PartitionKey key = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue("1970-01-01 00:00:00.123456789")),
                Arrays.asList(column));

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        key.write(new DataOutputStream(bytes));
        PartitionKey restored = PartitionKey.read(
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));

        Assertions.assertEquals(key, restored);
        Assertions.assertTrue(restored.getKeys().get(0)
                instanceof org.apache.doris.analysis.TimeStampNsLiteral);
        Assertions.assertEquals("1970-01-01 00:00:00.123456789",
                restored.getKeys().get(0).getStringValue());

        PartitionKey infinityMin = PartitionKey.createInfinityPartitionKey(Arrays.asList(column), false);
        ByteArrayOutputStream infinityBytes = new ByteArrayOutputStream();
        infinityMin.write(new DataOutputStream(infinityBytes));
        PartitionKey restoredInfinity = PartitionKey.read(
                new DataInputStream(new ByteArrayInputStream(infinityBytes.toByteArray())));
        Assertions.assertTrue(restoredInfinity.isMinValue());
        Assertions.assertEquals(infinityMin, restoredInfinity);

        PartitionKey legalMin = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue("1677-09-21 00:12:43.145224192")),
                Arrays.asList(column));
        ByteArrayOutputStream legalMinBytes = new ByteArrayOutputStream();
        legalMin.write(new DataOutputStream(legalMinBytes));
        PartitionKey restoredLegalMin = PartitionKey.read(
                new DataInputStream(new ByteArrayInputStream(legalMinBytes.toByteArray())));
        Assertions.assertFalse(restoredLegalMin.isMinValue());
        Assertions.assertEquals(legalMin, restoredLegalMin);
        Assertions.assertTrue(restoredInfinity.compareTo(restoredLegalMin) < 0);
    }

    @Test
    public void testInvalidTimeStampNsPartitionKeyFailsDeserialization() throws Exception {
        PartitionKey invalid = new PartitionKey();
        invalid.pushColumn(new TimeStampNsLiteral(
                1677, 9, 21, 0, 12, 43, 145224191), PrimitiveType.TIMESTAMP_NS);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        invalid.write(new DataOutputStream(bytes));

        JsonParseException exception = Assertions.assertThrows(JsonParseException.class, () -> PartitionKey.read(
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))));
        Assertions.assertTrue(exception.getMessage().contains("Invalid TIMESTAMP_NS partition key"));
    }

    private void assertTimeStampNsMinValue(String minValue, String nextValue) throws Exception {
        Column column = new Column("timestamp_ns", ScalarType.createTimeStampNsType());
        PartitionKey infinityMin = PartitionKey.createInfinityPartitionKey(Arrays.asList(column), false);
        PartitionKey literalMin = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue(minValue)), Arrays.asList(column));
        PartitionKey literalNext = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue(nextValue)), Arrays.asList(column));

        Assertions.assertTrue(infinityMin.isMinValue());
        Assertions.assertFalse(literalMin.isMinValue());
        Assertions.assertNotEquals(infinityMin, literalMin);
        Assertions.assertTrue(infinityMin.compareTo(literalMin) < 0);
        Assertions.assertFalse(literalNext.isMinValue());
        Assertions.assertEquals(literalNext, literalMin.successor());
    }

    @Test
    public void testUuidPartitionColumnRejected() {
        AnalysisException rangeException = Assertions.assertThrows(AnalysisException.class,
                () -> RangePartitionInfo.checkPartitionColumn(uuid));
        Assertions.assertEquals("Column[uuid] type[UUID] cannot be a range partition key.",
                rangeException.getDetailMessage());
        AnalysisException listException = Assertions.assertThrows(AnalysisException.class,
                () -> ListPartitionInfo.checkPartitionColumn(uuid));
        Assertions.assertEquals("Column[uuid] type[UUID] cannot be a list partition key.",
                listException.getDetailMessage());
    }

    @Test
    public void testUuidDistributionKey() throws Exception {
        PartitionKey key = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue("00112233-4455-6677-8899-aabbccddeeff")),
                Arrays.asList(uuid));
        Assertions.assertEquals("(\"00112233-4455-6677-8899-aabbccddeeff\")", key.toSql());
        Assertions.assertEquals(1460664532L, key.getHashValue());
    }

    @Test
    public void testTimestampTzPartitionKeyKeepsExplicitOffset() throws Exception {
        boolean originalRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().setTimeZone("America/New_York");

            PartitionKey key = PartitionKey.createPartitionKey(
                    Arrays.asList(new PartitionValue("2024-01-15 12:00:00 +00:00")),
                    Arrays.asList(timestampTz));

            DateLiteral literal = (DateLiteral) key.getKeys().get(0);
            Assertions.assertEquals(2024, literal.getYear());
            Assertions.assertEquals(1, literal.getMonth());
            Assertions.assertEquals(15, literal.getDay());
            Assertions.assertEquals(12, literal.getHour());
            Assertions.assertEquals(0, literal.getMinute());
            Assertions.assertEquals(0, literal.getSecond());
            Assertions.assertEquals(0, literal.getMicrosecond());
            Assertions.assertTrue(literal.getStringValue().startsWith("2024-01-15 12:00:00"));
            Assertions.assertTrue(literal.getStringValue().endsWith("+00:00"));
        } finally {
            ConnectContext.remove();
            FeConstants.runningUnitTest = originalRunningUnitTest;
        }
    }

    @Test
    public void testTimestampTzPartitionKeyAcceptsNamedTimezone() throws Exception {
        PartitionKey key = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue("2024-01-15 20:00:00Asia/Shanghai")),
                Arrays.asList(timestampTz));

        DateLiteral literal = (DateLiteral) key.getKeys().get(0);
        Assertions.assertEquals(2024, literal.getYear());
        Assertions.assertEquals(1, literal.getMonth());
        Assertions.assertEquals(15, literal.getDay());
        Assertions.assertEquals(12, literal.getHour());
        Assertions.assertEquals(0, literal.getMinute());
        Assertions.assertEquals(0, literal.getSecond());
        Assertions.assertEquals(0, literal.getMicrosecond());
        Assertions.assertTrue(literal.getStringValue().startsWith("2024-01-15 12:00:00"));
        Assertions.assertTrue(literal.getStringValue().endsWith("+00:00"));
    }

    @Test
    public void testTimestampTzPartitionKeyAcceptsLowercaseTimezone() throws Exception {
        PartitionKey key = PartitionKey.createPartitionKey(
                Arrays.asList(new PartitionValue("2024-01-15 12:00:00    uTc")),
                Arrays.asList(timestampTz));

        DateLiteral literal = (DateLiteral) key.getKeys().get(0);
        Assertions.assertEquals(2024, literal.getYear());
        Assertions.assertEquals(1, literal.getMonth());
        Assertions.assertEquals(15, literal.getDay());
        Assertions.assertEquals(12, literal.getHour());
        Assertions.assertEquals(0, literal.getMinute());
        Assertions.assertEquals(0, literal.getSecond());
        Assertions.assertEquals(0, literal.getMicrosecond());
        Assertions.assertTrue(literal.getStringValue().startsWith("2024-01-15 12:00:00"));
        Assertions.assertTrue(literal.getStringValue().endsWith("+00:00"));
    }

    @Test
    public void testTimestampTzPartitionKeyUsesSessionTimezoneWithoutExplicitOffset() throws Exception {
        boolean originalRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().setTimeZone("America/New_York");

            PartitionKey key = PartitionKey.createPartitionKey(
                    Arrays.asList(new PartitionValue("2024-01-15 12:00:00")),
                    Arrays.asList(timestampTz));

            DateLiteral literal = (DateLiteral) key.getKeys().get(0);
            Assertions.assertEquals(2024, literal.getYear());
            Assertions.assertEquals(1, literal.getMonth());
            Assertions.assertEquals(15, literal.getDay());
            Assertions.assertEquals(17, literal.getHour());
            Assertions.assertEquals(0, literal.getMinute());
            Assertions.assertEquals(0, literal.getSecond());
            Assertions.assertEquals(0, literal.getMicrosecond());
            Assertions.assertTrue(literal.getStringValue().startsWith("2024-01-15 17:00:00"));
            Assertions.assertTrue(literal.getStringValue().endsWith("+00:00"));
        } finally {
            ConnectContext.remove();
            FeConstants.runningUnitTest = originalRunningUnitTest;
        }
    }

    @Test
    public void testListTimestampTzPartitionKeyAcceptsNamedTimezone() throws Exception {
        // LIST path: createListPartitionKeyWithTypes must parse named timezones
        // the same way createPartitionKey does, routing through TimestampTzLiteral.
        PartitionKey key = PartitionKey.createListPartitionKeyWithTypes(
                Arrays.asList(new PartitionValue("2024-01-15 20:00:00Asia/Shanghai")),
                Arrays.asList((Type) ScalarType.createTimeStampTzType(6)),
                false);

        DateLiteral literal = (DateLiteral) key.getKeys().get(0);
        // Asia/Shanghai (UTC+8) → 20:00 - 8h = 12:00 UTC
        Assertions.assertEquals(2024, literal.getYear());
        Assertions.assertEquals(1, literal.getMonth());
        Assertions.assertEquals(15, literal.getDay());
        Assertions.assertEquals(12, literal.getHour());
        Assertions.assertEquals(0, literal.getMinute());
        Assertions.assertEquals(0, literal.getSecond());
        Assertions.assertTrue(literal.getStringValue().startsWith("2024-01-15 12:00:00"));
        Assertions.assertTrue(literal.getStringValue().endsWith("+00:00"));
    }

    @Test
    public void testListTimestampTzPartitionKeyAcceptsLowercaseTimezone() throws Exception {
        // LIST path: lowercase timezone names like "uTc" must be recognized.
        PartitionKey key = PartitionKey.createListPartitionKeyWithTypes(
                Arrays.asList(new PartitionValue("2024-01-15 12:00:00 uTc")),
                Arrays.asList((Type) ScalarType.createTimeStampTzType(6)),
                false);

        DateLiteral literal = (DateLiteral) key.getKeys().get(0);
        // uTc = UTC → no offset change
        Assertions.assertEquals(2024, literal.getYear());
        Assertions.assertEquals(1, literal.getMonth());
        Assertions.assertEquals(15, literal.getDay());
        Assertions.assertEquals(12, literal.getHour());
        Assertions.assertEquals(0, literal.getMinute());
        Assertions.assertEquals(0, literal.getSecond());
        Assertions.assertTrue(literal.getStringValue().startsWith("2024-01-15 12:00:00"));
        Assertions.assertTrue(literal.getStringValue().endsWith("+00:00"));
    }

    @Test
    public void testListTimestampTzPartitionKeyKeepsExplicitOffset() throws Exception {
        // LIST path: explicit +00:00 offset must be preserved as UTC.
        PartitionKey key = PartitionKey.createListPartitionKeyWithTypes(
                Arrays.asList(new PartitionValue("2024-01-15 12:00:00+00:00")),
                Arrays.asList((Type) ScalarType.createTimeStampTzType(6)),
                false);

        DateLiteral literal = (DateLiteral) key.getKeys().get(0);
        Assertions.assertEquals(2024, literal.getYear());
        Assertions.assertEquals(1, literal.getMonth());
        Assertions.assertEquals(15, literal.getDay());
        Assertions.assertEquals(12, literal.getHour());
        Assertions.assertEquals(0, literal.getMinute());
        Assertions.assertEquals(0, literal.getSecond());
        Assertions.assertTrue(literal.getStringValue().startsWith("2024-01-15 12:00:00"));
        Assertions.assertTrue(literal.getStringValue().endsWith("+00:00"));
    }
}
