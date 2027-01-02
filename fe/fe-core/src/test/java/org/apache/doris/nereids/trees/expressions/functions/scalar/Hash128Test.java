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

package org.apache.doris.nereids.trees.expressions.functions.scalar;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BitmapType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.GeographyType;
import org.apache.doris.nereids.types.GeometryType;
import org.apache.doris.nereids.types.HllType;
import org.apache.doris.nereids.types.IPv4Type;
import org.apache.doris.nereids.types.IPv6Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.QuantileStateType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.TimeV2Type;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.UuidType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.VariantType;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;

class Hash128Test {

    @Test
    void testCustomSignaturePreservesHeterogeneousArgTypes() {
        SlotReference intSlot = new SlotReference("a", IntegerType.INSTANCE, true);
        SlotReference strSlot = new SlotReference("b", VarcharType.SYSTEM_DEFAULT, true);
        SlotReference dblSlot = new SlotReference("c", DoubleType.INSTANCE, false);
        NullLiteral nullLit = new NullLiteral();

        Hash128 fn = new Hash128(intSlot, strSlot, dblSlot, nullLit);
        Assertions.assertEquals("hash_128", fn.getName());
        Assertions.assertFalse(fn.nullable());
        Assertions.assertEquals(LargeIntType.INSTANCE, fn.getDataType());

        FunctionSignature sig = fn.customSignature();
        Assertions.assertEquals(LargeIntType.INSTANCE, sig.returnType);
        Assertions.assertEquals(
                ImmutableList.of(IntegerType.INSTANCE, VarcharType.SYSTEM_DEFAULT,
                        DoubleType.INSTANCE, NullType.INSTANCE),
                sig.argumentsTypes);
        Assertions.assertDoesNotThrow(fn::checkLegalityBeforeTypeCoercion);

        // Mixed-scale DECIMALV3, DECIMALV2, and DATETIMEV2 must NOT undergo default precision promotion.
        DecimalV3Type dec20s10 = DecimalV3Type.createDecimalV3Type(20, 10);
        DecimalV3Type dec38s0 = DecimalV3Type.createDecimalV3Type(38, 0);
        DateTimeV2Type dt0 = DateTimeV2Type.of(0);
        DateTimeV2Type dt6 = DateTimeV2Type.of(6);
        Hash128 mixedPrecisionFn = new Hash128(
                new SlotReference("d1", dec20s10, true),
                new SlotReference("d2", dec38s0, true),
                new SlotReference("dv2", DecimalV2Type.createDecimalV2Type(10, 2), true),
                new SlotReference("t0", dt0, true),
                new SlotReference("t6", dt6, true));
        FunctionSignature computed = mixedPrecisionFn.computeSignature(mixedPrecisionFn.customSignature());
        Assertions.assertEquals(LargeIntType.INSTANCE, computed.returnType);
        Assertions.assertEquals(
                ImmutableList.of(dec20s10, dec38s0, DecimalV2Type.createDecimalV2Type(10, 2), dt0, dt6),
                computed.argumentsTypes);
    }

    @Test
    void testSupportedAndUnsupportedTypes() {
        Assertions.assertTrue(Hash128.isSupportedType(NullType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(BooleanType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(TinyIntType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(SmallIntType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(IntegerType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(BigIntType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(LargeIntType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(FloatType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(DoubleType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(TimeV2Type.SYSTEM_DEFAULT));
        Assertions.assertTrue(Hash128.isSupportedType(DecimalV2Type.SYSTEM_DEFAULT));
        Assertions.assertTrue(Hash128.isSupportedType(DecimalV3Type.createDecimalV3Type(18, 4)));
        Assertions.assertTrue(Hash128.isSupportedType(DateV2Type.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(DateTimeV2Type.SYSTEM_DEFAULT));
        Assertions.assertTrue(Hash128.isSupportedType(TimeStampTzType.SYSTEM_DEFAULT));
        Assertions.assertTrue(Hash128.isSupportedType(TimeStampNsType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(IPv4Type.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(IPv6Type.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(UuidType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(CharType.createCharType(10)));
        Assertions.assertTrue(Hash128.isSupportedType(VarcharType.SYSTEM_DEFAULT));
        Assertions.assertTrue(Hash128.isSupportedType(StringType.INSTANCE));
        Assertions.assertTrue(Hash128.isSupportedType(VarBinaryType.INSTANCE));

        Assertions.assertFalse(Hash128.isSupportedType(DateType.INSTANCE));
        Assertions.assertFalse(Hash128.isSupportedType(DateTimeType.INSTANCE));
        Assertions.assertFalse(Hash128.isSupportedType(ArrayType.of(IntegerType.INSTANCE)));
        Assertions.assertFalse(Hash128.isSupportedType(MapType.of(IntegerType.INSTANCE, StringType.INSTANCE)));
        Assertions.assertFalse(Hash128.isSupportedType(new StructType(
                ImmutableList.of(new StructField("f", IntegerType.INSTANCE, true, "")))));
        Assertions.assertFalse(Hash128.isSupportedType(JsonType.INSTANCE));
        Assertions.assertFalse(Hash128.isSupportedType(VariantType.INSTANCE));
        Assertions.assertFalse(Hash128.isSupportedType(BitmapType.INSTANCE));
        Assertions.assertFalse(Hash128.isSupportedType(HllType.INSTANCE));
        Assertions.assertFalse(Hash128.isSupportedType(QuantileStateType.INSTANCE));
        Assertions.assertFalse(Hash128.isSupportedType(new GeographyType("OGC:CRS84", "spherical")));
        Assertions.assertFalse(Hash128.isSupportedType(new GeometryType("OGC:CRS84")));
    }

    @Test
    void testRejectsEmptyAndUnsupportedArgs() {
        Hash128 empty = new Hash128(Collections.emptyList());
        Assertions.assertThrows(AnalysisException.class, empty::checkLegalityBeforeTypeCoercion);

        Hash128 withArray = new Hash128(
                new SlotReference("arr", ArrayType.of(IntegerType.INSTANCE), true));
        Assertions.assertThrows(AnalysisException.class, withArray::checkLegalityBeforeTypeCoercion);

        Hash128 withDateV1 = new Hash128(
                new SlotReference("d", DateType.INSTANCE, true));
        Assertions.assertThrows(AnalysisException.class, withDateV1::checkLegalityBeforeTypeCoercion);
    }
}
