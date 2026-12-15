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

package org.apache.doris.common.io;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Base64;

public class BitmapValueTest {

    @Test
    public void testVarint64IntEncode() throws IOException {
        long[] sourceValue = {0, 1000, Integer.MAX_VALUE, Long.MAX_VALUE};
        for (long value : sourceValue) {
            ByteArrayOutputStream byteArrayOutput = new ByteArrayOutputStream();
            DataOutput output = new DataOutputStream(byteArrayOutput);
            Codec.encodeVarint64(value, output);
            Assertions.assertEquals(value, Codec.decodeVarint64(new DataInputStream(new ByteArrayInputStream(byteArrayOutput.toByteArray()))));
        }
    }

    @Test
    public void testBitmapTypeTransfer() {
        BitmapValue bitmapValue = new BitmapValue();
        Assertions.assertTrue(bitmapValue.getBitmapType() == BitmapValue.EMPTY);

        bitmapValue.add(1);
        Assertions.assertTrue(bitmapValue.getBitmapType() == BitmapValue.SINGLE_VALUE);

        bitmapValue.add(2);
        Assertions.assertTrue(bitmapValue.getBitmapType() == BitmapValue.BITMAP_VALUE);

        bitmapValue.clear();
        Assertions.assertTrue(bitmapValue.getBitmapType() == BitmapValue.EMPTY);
    }

    @Test
    public void testBitmapValueAdd() {
        // test add int
        BitmapValue bitmapValue1 = new BitmapValue();
        for (int i = 0; i < 10; i++) {
            bitmapValue1.add(i);
        }
        for (int i = 0; i < 10; i++) {
            Assertions.assertTrue(bitmapValue1.contains(i));
        }
        Assertions.assertFalse(bitmapValue1.contains(11));

        // test add long
        BitmapValue bitmapValue2 = new BitmapValue();
        for (long i = Long.MAX_VALUE; i > Long.MAX_VALUE - 10; i--) {
            bitmapValue2.add(i);
        }
        for (long i = Long.MAX_VALUE; i > Long.MAX_VALUE - 10; i--) {
            Assertions.assertTrue(bitmapValue2.contains(i));
        }
        Assertions.assertFalse(bitmapValue2.contains(0));

        // test add int and long
        for (int i = 0; i < 10; i++) {
            bitmapValue2.add(i);
        }

        for (long i = Long.MAX_VALUE; i > Long.MAX_VALUE - 10; i--) {
            Assertions.assertTrue(bitmapValue2.contains(i));
        }
        for (int i = 0; i < 10; i++) {
            Assertions.assertTrue(bitmapValue2.contains(i));
        }
        Assertions.assertFalse(bitmapValue2.contains(100));

        // test distinct
        BitmapValue bitmapValue = new BitmapValue();
        bitmapValue.add(1);
        bitmapValue.add(1);
        Assertions.assertTrue(bitmapValue.getBitmapType() == BitmapValue.SINGLE_VALUE);
        Assertions.assertTrue(bitmapValue.cardinality() == 1);
    }

    @Test
    public void testEmptyXorBitmapOwnsResult() {
        BitmapValue right = new BitmapValue();
        right.add(20);
        right.add(30);
        BitmapValue result = new BitmapValue();

        result.xor(right);
        Assertions.assertEquals(right, result);
        result.add(40);
        Assertions.assertFalse(right.contains(40));
    }

    @Test
    public void testSingleXorBitmap() {
        BitmapValue right = new BitmapValue();
        right.add(20);
        right.add(30);
        BitmapValue disjoint = new BitmapValue();
        disjoint.add(Long.MAX_VALUE);

        disjoint.xor(right);
        Assertions.assertEquals(3, disjoint.cardinality());
        Assertions.assertTrue(disjoint.contains(Long.MAX_VALUE));
        Assertions.assertTrue(disjoint.contains(20));
        Assertions.assertTrue(disjoint.contains(30));
        Assertions.assertEquals(2, right.cardinality());

        BitmapValue overlapping = new BitmapValue();
        overlapping.add(20);
        overlapping.xor(right);
        Assertions.assertEquals(1, overlapping.cardinality());
        Assertions.assertTrue(overlapping.contains(30));
        Assertions.assertTrue(right.contains(20));
    }

    @Test
    public void testBitmapValueAnd() {
        // empty and empty
        BitmapValue bitmapValue1 = new BitmapValue();
        BitmapValue bitmapValue1Dot1 = new BitmapValue();
        bitmapValue1.and(bitmapValue1Dot1);
        Assertions.assertTrue(bitmapValue1.getBitmapType() == BitmapValue.EMPTY);
        Assertions.assertTrue(bitmapValue1.cardinality() == 0);

        // empty and single value
        BitmapValue bitmapValue2 = new BitmapValue();
        BitmapValue bitmapValue2Dot1 = new BitmapValue();
        bitmapValue2Dot1.add(1);
        bitmapValue2.and(bitmapValue2Dot1);
        Assertions.assertTrue(bitmapValue2.getBitmapType() == BitmapValue.EMPTY);
        Assertions.assertTrue(bitmapValue2.cardinality() == 0);

        // empty and bitmap
        BitmapValue bitmapValue3 = new BitmapValue();
        BitmapValue bitmapValue3Dot1 = new BitmapValue();
        bitmapValue3Dot1.add(1);
        bitmapValue3Dot1.add(2);
        bitmapValue3.and(bitmapValue3Dot1);
        Assertions.assertTrue(bitmapValue2.getBitmapType() == BitmapValue.EMPTY);
        Assertions.assertTrue(bitmapValue3.cardinality() == 0);

        // single value and empty
        BitmapValue bitmapValue4 = new BitmapValue();
        bitmapValue4.add(1);
        BitmapValue bitmapValue4Dot1 = new BitmapValue();
        bitmapValue4.and(bitmapValue4Dot1);
        Assertions.assertTrue(bitmapValue4.getBitmapType() == BitmapValue.EMPTY);
        Assertions.assertTrue(bitmapValue4.cardinality() == 0);

        // single value and single value
        BitmapValue bitmapValue5 = new BitmapValue();
        bitmapValue5.add(1);
        BitmapValue bitmapValue5Dot1 = new BitmapValue();
        bitmapValue5Dot1.add(1);
        bitmapValue5.and(bitmapValue5Dot1);
        Assertions.assertTrue(bitmapValue5.getBitmapType() == BitmapValue.SINGLE_VALUE);
        Assertions.assertTrue(bitmapValue5.contains(1));

        bitmapValue5.clear();
        bitmapValue5Dot1.clear();
        bitmapValue5.add(1);
        bitmapValue5Dot1.add(2);
        bitmapValue5.and(bitmapValue5Dot1);
        Assertions.assertTrue(bitmapValue5.getBitmapType() == BitmapValue.EMPTY);

        // single value and bitmap
        BitmapValue bitmapValue6 = new BitmapValue();
        bitmapValue6.add(1);
        BitmapValue bitmapValue6Dot1 = new BitmapValue();
        bitmapValue6Dot1.add(1);
        bitmapValue6Dot1.add(2);
        bitmapValue6.and(bitmapValue6Dot1);
        Assertions.assertTrue(bitmapValue6.getBitmapType() == BitmapValue.SINGLE_VALUE);

        bitmapValue6.clear();
        bitmapValue6.add(3);
        bitmapValue6.and(bitmapValue6Dot1);
        Assertions.assertTrue(bitmapValue6.getBitmapType() == BitmapValue.EMPTY);

        // bitmap and empty
        BitmapValue bitmapValue7 = new BitmapValue();
        bitmapValue7.add(1);
        bitmapValue7.add(2);
        BitmapValue bitmapValue7Dot1 = new BitmapValue();
        bitmapValue7.and(bitmapValue7Dot1);
        Assertions.assertTrue(bitmapValue7.getBitmapType() == BitmapValue.EMPTY);

        // bitmap and single value
        BitmapValue bitmapValue8 = new BitmapValue();
        bitmapValue8.add(1);
        bitmapValue8.add(2);
        BitmapValue bitmapValue8Dot1 = new BitmapValue();
        bitmapValue8Dot1.add(1);
        bitmapValue8.and(bitmapValue8Dot1);
        Assertions.assertTrue(bitmapValue8.getBitmapType() == BitmapValue.SINGLE_VALUE);

        bitmapValue8.clear();
        bitmapValue8.add(2);
        bitmapValue8.add(3);
        bitmapValue8.and(bitmapValue8Dot1);
        Assertions.assertTrue(bitmapValue8.getBitmapType() == BitmapValue.EMPTY);

        // bitmap and bitmap
        BitmapValue bitmapValue9 = new BitmapValue();
        bitmapValue9.add(1);
        bitmapValue9.add(2);
        BitmapValue bitmapValue9Dot1 = new BitmapValue();
        bitmapValue9Dot1.add(2);
        bitmapValue9Dot1.add(3);
        bitmapValue9.and(bitmapValue9Dot1);
        Assertions.assertTrue(bitmapValue9.getBitmapType() == BitmapValue.SINGLE_VALUE);

        bitmapValue9.clear();
        bitmapValue9.add(4);
        bitmapValue9.add(5);
        bitmapValue9.and(bitmapValue9Dot1);
        Assertions.assertTrue(bitmapValue9.getBitmapType() == BitmapValue.EMPTY);

        bitmapValue9.clear();
        bitmapValue9.add(2);
        bitmapValue9.add(3);
        bitmapValue9.add(4);
        bitmapValue9.and(bitmapValue9Dot1);
        Assertions.assertTrue(bitmapValue9.getBitmapType() == BitmapValue.BITMAP_VALUE);
        Assertions.assertTrue(bitmapValue9.equals(bitmapValue9Dot1));

    }

    @Test
    public void testBitmapValueOr() {
        // empty or empty
        BitmapValue bitmapValue1 = new BitmapValue();
        BitmapValue bitmapValue1Dot1 = new BitmapValue();
        bitmapValue1.or(bitmapValue1Dot1);
        Assertions.assertTrue(bitmapValue1.getBitmapType() == BitmapValue.EMPTY);

        // empty or single value
        BitmapValue bitmapValue2 = new BitmapValue();
        BitmapValue bitmapValue2Dot1 = new BitmapValue();
        bitmapValue2Dot1.add(1);
        bitmapValue2.or(bitmapValue2Dot1);
        Assertions.assertTrue(bitmapValue2.getBitmapType() == BitmapValue.SINGLE_VALUE);

        // empty or bitmap
        BitmapValue bitmapValue3 = new BitmapValue();
        BitmapValue bitmapValue3Dot1 = new BitmapValue();
        bitmapValue3Dot1.add(1);
        bitmapValue3Dot1.add(2);
        bitmapValue3.or(bitmapValue3Dot1);
        Assertions.assertTrue(bitmapValue3.getBitmapType() == BitmapValue.BITMAP_VALUE);

        // single or and empty
        BitmapValue bitmapValue4 = new BitmapValue();
        BitmapValue bitmapValue4Dot1 = new BitmapValue();
        bitmapValue4.add(1);
        bitmapValue4.or(bitmapValue4Dot1);
        Assertions.assertTrue(bitmapValue4.getBitmapType() == BitmapValue.SINGLE_VALUE);

        // single or and single value
        BitmapValue bitmapValue5 = new BitmapValue();
        BitmapValue bitmapValue5Dot1 = new BitmapValue();
        bitmapValue5.add(1);
        bitmapValue5Dot1.add(1);
        bitmapValue5.or(bitmapValue5Dot1);
        Assertions.assertTrue(bitmapValue5.getBitmapType() == BitmapValue.SINGLE_VALUE);

        bitmapValue5.clear();
        bitmapValue5.add(2);
        bitmapValue5.or(bitmapValue5Dot1);
        Assertions.assertTrue(bitmapValue5.getBitmapType() == BitmapValue.BITMAP_VALUE);

        // single or and bitmap
        BitmapValue bitmapValue6 = new BitmapValue();
        BitmapValue bitmapValue6Dot1 = new BitmapValue();
        bitmapValue6.add(1);
        bitmapValue6Dot1.add(1);
        bitmapValue6Dot1.add(2);
        bitmapValue6.or(bitmapValue6Dot1);
        Assertions.assertTrue(bitmapValue6.getBitmapType() == BitmapValue.BITMAP_VALUE);

        // bitmap or empty
        BitmapValue bitmapValue7 = new BitmapValue();
        bitmapValue7.add(1);
        bitmapValue7.add(2);
        BitmapValue bitmapValue7Dot1 = new BitmapValue();
        bitmapValue7.or(bitmapValue7Dot1);
        Assertions.assertTrue(bitmapValue7.getBitmapType() == BitmapValue.BITMAP_VALUE);

        // bitmap or single value
        BitmapValue bitmapValue8 = new BitmapValue();
        bitmapValue8.add(1);
        bitmapValue8.add(2);
        BitmapValue bitmapValue8Dot1 = new BitmapValue();
        bitmapValue8Dot1.add(1);
        bitmapValue8.or(bitmapValue8Dot1);
        Assertions.assertTrue(bitmapValue8.getBitmapType() == BitmapValue.BITMAP_VALUE);

        // bitmap or bitmap
        BitmapValue bitmapValue9 = new BitmapValue();
        bitmapValue9.add(1);
        bitmapValue9.add(2);
        BitmapValue bitmapValue9Dot1 = new BitmapValue();
        bitmapValue9.or(bitmapValue9Dot1);
        Assertions.assertTrue(bitmapValue9.getBitmapType() == BitmapValue.BITMAP_VALUE);
    }

    @Test
    public void testBitmapValueSerializeAndDeserialize() throws IOException {
        // empty
        BitmapValue serializeBitmapValue = new BitmapValue();
        ByteArrayOutputStream emptyOutputStream = new ByteArrayOutputStream();
        DataOutput output = new DataOutputStream(emptyOutputStream);
        serializeBitmapValue.serialize(output);

        DataInputStream emptyInputStream = new DataInputStream(new ByteArrayInputStream(emptyOutputStream.toByteArray()));
        BitmapValue deserializeBitmapValue = new BitmapValue();
        deserializeBitmapValue.deserialize(emptyInputStream);

        Assertions.assertTrue(serializeBitmapValue.equals(deserializeBitmapValue));

        // single value
        BitmapValue serializeSingleValueBitmapValue = new BitmapValue();
        // unsigned 32-bit
        long unsigned32bit = Integer.MAX_VALUE;
        serializeSingleValueBitmapValue.add(unsigned32bit + 1);
        ByteArrayOutputStream singleValueOutputStream = new ByteArrayOutputStream();
        DataOutput singleValueOutput = new DataOutputStream(singleValueOutputStream);
        serializeSingleValueBitmapValue.serialize(singleValueOutput);

        DataInputStream singleValueInputStream = new DataInputStream(new ByteArrayInputStream(singleValueOutputStream.toByteArray()));
        BitmapValue deserializeSingleValueBitmapValue = new BitmapValue();
        deserializeSingleValueBitmapValue.deserialize(singleValueInputStream);

        Assertions.assertTrue(serializeSingleValueBitmapValue.equals(deserializeSingleValueBitmapValue));

        // bitmap
        // case 1 : 32-bit bitmap
        BitmapValue serializeBitmapBitmapValue = new BitmapValue();
        for (int i = 0; i < 10; i++) {
            serializeBitmapBitmapValue.add(i);
        }
        ByteArrayOutputStream bitmapOutputStream = new ByteArrayOutputStream();
        DataOutput bitmapOutput = new DataOutputStream(bitmapOutputStream);
        serializeBitmapBitmapValue.serialize(bitmapOutput);

        DataInputStream bitmapInputStream = new DataInputStream(new ByteArrayInputStream(bitmapOutputStream.toByteArray()));
        BitmapValue deserializeBitmapBitmapValue = new BitmapValue();
        deserializeBitmapBitmapValue.deserialize(bitmapInputStream);

        Assertions.assertTrue(serializeBitmapBitmapValue.equals(deserializeBitmapBitmapValue));


        // bitmap
        // case 2 : 64-bit bitmap
        BitmapValue serializeBitmapBitmapValue64 = new BitmapValue();
        for (long i = Long.MAX_VALUE; i > Long.MAX_VALUE - 10; i--) {
            serializeBitmapBitmapValue64.add(i);
        }
        ByteArrayOutputStream bitmapOutputStream64 = new ByteArrayOutputStream();
        DataOutput bitmapOutput64 = new DataOutputStream(bitmapOutputStream64);
        serializeBitmapBitmapValue64.serialize(bitmapOutput64);

        DataInputStream bitmapInputStream64 = new DataInputStream(new ByteArrayInputStream(bitmapOutputStream64.toByteArray()));
        BitmapValue deserializeBitmapBitmapValue64 = new BitmapValue();
        deserializeBitmapBitmapValue64.deserialize(bitmapInputStream64);

        Assertions.assertTrue(serializeBitmapBitmapValue64.equals(deserializeBitmapBitmapValue64));
    }

    @Test
    public void testIs32BitsEnough() {
        BitmapValue bitmapValue = new BitmapValue();
        bitmapValue.add(0);
        bitmapValue.add(2);
        bitmapValue.add(Integer.MAX_VALUE);
        // unsigned 32-bit
        long unsigned32bit = Integer.MAX_VALUE;
        bitmapValue.add(unsigned32bit + 1);

        Assertions.assertTrue(bitmapValue.is32BitsEnough());

        bitmapValue.add(Long.MAX_VALUE);
        Assertions.assertFalse(bitmapValue.is32BitsEnough());
    }

    @Test
    public void testCardinality() {
        BitmapValue bitmapValue = new BitmapValue();

        Assertions.assertTrue(bitmapValue.cardinality() == 0);

        bitmapValue.add(0);
        bitmapValue.add(0);
        bitmapValue.add(-1);
        bitmapValue.add(-1);
        bitmapValue.add(Integer.MAX_VALUE);
        bitmapValue.add(Integer.MAX_VALUE);
        bitmapValue.add(-Integer.MAX_VALUE);
        bitmapValue.add(-Integer.MAX_VALUE);
        bitmapValue.add(Long.MAX_VALUE);
        bitmapValue.add(Long.MAX_VALUE);
        bitmapValue.add(-Long.MAX_VALUE);
        bitmapValue.add(-Long.MAX_VALUE);

        Assertions.assertTrue(bitmapValue.cardinality() == 6);
    }

    @Test
    public void testContains() {
        // empty
        BitmapValue bitmapValue = new BitmapValue();
        Assertions.assertFalse(bitmapValue.contains(1));

        // single value
        bitmapValue.add(1);
        Assertions.assertTrue(bitmapValue.contains(1));
        Assertions.assertFalse(bitmapValue.contains(2));

        // bitmap
        bitmapValue.add(2);
        Assertions.assertTrue(bitmapValue.contains(1));
        Assertions.assertTrue(bitmapValue.contains(2));
        Assertions.assertFalse(bitmapValue.contains(12));
    }

    @Test
    public void testEqual() {
        // empty == empty
        BitmapValue emp1 = new BitmapValue();
        BitmapValue emp2 = new BitmapValue();
        Assertions.assertTrue(emp1.equals(emp2));
        // empty == single value
        emp2.add(1);
        Assertions.assertFalse(emp1.equals(emp2));
        // empty == bitmap
        emp2.add(2);
        Assertions.assertFalse(emp1.equals(emp2));

        // single value = empty
        BitmapValue sgv = new BitmapValue();
        sgv.add(1);
        BitmapValue emp3 = new BitmapValue();
        Assertions.assertFalse(sgv.equals(emp3));
        // single value = single value
        BitmapValue sgv1 = new BitmapValue();
        sgv1.add(1);
        BitmapValue sgv2 = new BitmapValue();
        sgv2.add(2);
        Assertions.assertTrue(sgv.equals(sgv1));
        Assertions.assertFalse(sgv.equals(sgv2));
        // single value = bitmap
        sgv2.add(3);
        Assertions.assertFalse(sgv.equals(sgv2));

        // bitmap == empty
        BitmapValue bitmapValue = new BitmapValue();
        bitmapValue.add(1);
        bitmapValue.add(2);
        BitmapValue emp4 = new BitmapValue();
        Assertions.assertFalse(bitmapValue.equals(emp4));
        // bitmap == singlevalue
        BitmapValue sgv3 = new BitmapValue();
        sgv3.add(1);
        Assertions.assertFalse(bitmapValue.equals(sgv3));
        // bitmap == bitmap
        BitmapValue bitmapValue1 = new BitmapValue();
        bitmapValue1.add(1);
        BitmapValue bitmapValue2 = new BitmapValue();
        bitmapValue2.add(1);
        bitmapValue2.add(2);
        Assertions.assertTrue(bitmapValue.equals(bitmapValue2));
        Assertions.assertFalse(bitmapValue.equals(bitmapValue1));
    }


    @Test
    public void testBitmapOrDeepCopy() {
        // this test is added for issue #6452
        // baseIndex bitmap type == Roaring64Map
        BitmapValue baseIndex1 = new BitmapValue();
        baseIndex1.add(1L);
        baseIndex1.add(2L);
        //rollupIndex bitmap type == Roaring64Map
        BitmapValue rollup1 = new BitmapValue();
        rollup1.add(3L);
        rollup1.add(4L);
        Assertions.assertTrue(rollup1.getBitmapType() == BitmapValue.BITMAP_VALUE);
        BitmapValue bitmapValMerge = new BitmapValue();
        // or operator is supposed to deep copy Roaring64Map object
        bitmapValMerge.or(baseIndex1);
        bitmapValMerge.or(rollup1);
        Assertions.assertTrue(bitmapValMerge.getBitmapType() == BitmapValue.BITMAP_VALUE);

        Assertions.assertTrue(baseIndex1.cardinality() == 2L);
        Assertions.assertTrue(rollup1.cardinality() == 2L);
        Assertions.assertTrue(bitmapValMerge.cardinality() == 4L);

        //rollupIndex bitmap type == SINGLE_VALUE
        BitmapValue rollup2 = new BitmapValue();
        rollup2.add(5L);

        BitmapValue singleValMerge = new BitmapValue();
        singleValMerge.or(rollup2);
        Assertions.assertTrue(singleValMerge.getBitmapType() == BitmapValue.SINGLE_VALUE);
        singleValMerge.or(baseIndex1);
        // update merged bitmap and check whether the original bitmap changed
        singleValMerge.add(6L);
        singleValMerge.add(7L);
        Assertions.assertTrue(singleValMerge.cardinality() == 5L);
        Assertions.assertTrue(baseIndex1.cardinality() == 2L);
        Assertions.assertTrue(rollup2.cardinality() == 1L);

    }

    @Test
    public void testDeserializeBeSetPayload() throws IOException {
        // Cross-language fixtures produced by BE (bitmap_to_base64) with enable_set_in_bitmap_value=true.
        // Layout: TypeCode::SET(0x05) | count(1 byte) | count * uint64 little-endian values.
        // A Java writer-to-reader round trip cannot cover this, because the Java serializer never
        // emits SET.

        // {1, 3, 5}
        assertSetFixture("BQMBAAAAAAAAAAMAAAAAAAAABQAAAAAAAAA=", 1L, 3L, 5L);
        // {0}
        assertSetFixture("BQEAAAAAAAAAAA==", 0L);
        // {4294967296} = 2^32, the first value that does not fit in 32 bits
        assertSetFixture("BQEAAAAAAQAAAA==", 4294967296L);
        // {Long.MAX_VALUE} = 0x7FFFFFFFFFFFFFFF
        assertSetFixture("BQH/////////fw==", Long.MAX_VALUE);
        // {0xFFFFFFFFFFFFFFFF} = UINT64_MAX, read back as the same bit pattern
        assertSetFixture("BQH//////////w==", -1L);

        // 32 values, the largest legal SET payload
        long[] boundary = new long[BitmapValue.SET_TYPE_THRESHOLD];
        for (int i = 0; i < boundary.length; i++) {
            boundary[i] = i;
        }
        assertSetFixture(encodeSetFixture(boundary), boundary);
    }

    @Test
    public void testDeserializeBeSetPayloadRejectsOverThresholdCount() {
        // count = 33 exceeds BE's SET_TYPE_THRESHOLD, so the payload cannot come from a sane BE.
        byte[] bytes = new byte[2 + 8 * 33];
        bytes[0] = (byte) BitmapValue.SET;
        bytes[1] = 33;
        BitmapValue bitmapValue = new BitmapValue();
        Assertions.assertThrows(RuntimeException.class, () -> bitmapValue.deserialize(
                new DataInputStream(new ByteArrayInputStream(bytes))));
    }

    @Test
    public void testDeserializeBeSetPayloadRejectsTruncatedInput() {
        // {1, 3, 5} without the payload bytes: the declared count is not backed by data.
        byte[] bytes = {(byte) BitmapValue.SET, 3};
        BitmapValue bitmapValue = new BitmapValue();
        Assertions.assertThrows(IOException.class, () -> bitmapValue.deserialize(
                new DataInputStream(new ByteArrayInputStream(bytes))));
    }

    @Test
    public void testDeserializeBeSetPayloadWithDuplicateValues() throws IOException {
        // BE rejects a flag-5 payload carrying duplicates, but the FE is a reader of data it did not
        // write. Folding duplicates through add() keeps the payload usable and yields the same set
        // semantics as the BE side would after deduplication.
        byte[] bytes = new byte[2 + 8 * 3];
        bytes[0] = (byte) BitmapValue.SET;
        bytes[1] = 3;
        writeLeLong(bytes, 2, 7L);
        writeLeLong(bytes, 10, 7L);
        writeLeLong(bytes, 18, 9L);

        BitmapValue bitmapValue = new BitmapValue();
        bitmapValue.deserialize(new DataInputStream(new ByteArrayInputStream(bytes)));

        Assertions.assertEquals(2L, bitmapValue.cardinality());
        Assertions.assertTrue(bitmapValue.contains(7L));
        Assertions.assertTrue(bitmapValue.contains(9L));
    }

    private static void assertSetFixture(String base64, long... expectedValues) throws IOException {
        byte[] bytes = Base64.getDecoder().decode(base64);
        Assertions.assertEquals(BitmapValue.SET, bytes[0] & 0xFF);
        BitmapValue bitmapValue = new BitmapValue();
        bitmapValue.deserialize(new DataInputStream(new ByteArrayInputStream(bytes)));
        Assertions.assertEquals(expectedValues.length, bitmapValue.cardinality());
        for (long value : expectedValues) {
            Assertions.assertTrue(bitmapValue.contains(value), "missing value " + value);
        }
    }

    private static String encodeSetFixture(long... values) {
        byte[] bytes = new byte[2 + 8 * values.length];
        bytes[0] = (byte) BitmapValue.SET;
        bytes[1] = (byte) values.length;
        for (int i = 0; i < values.length; i++) {
            writeLeLong(bytes, 2 + 8 * i, values[i]);
        }
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static void writeLeLong(byte[] bytes, int offset, long value) {
        for (int i = 0; i < Long.BYTES; i++) {
            bytes[offset + i] = (byte) (value >>> (8 * i));
        }
    }

    @Test
    public void testToString() {
        BitmapValue empty = new BitmapValue();
        Assertions.assertTrue(empty.toString().equals("{}"));

        BitmapValue singleValue = new BitmapValue();
        singleValue.add(1);
        Assertions.assertTrue(singleValue.toString().equals("{1}"));


        BitmapValue bitmap = new BitmapValue();
        bitmap.add(1);
        bitmap.add(2);
        Assertions.assertTrue(bitmap.toString().equals("{1,2}"));
    }

}
