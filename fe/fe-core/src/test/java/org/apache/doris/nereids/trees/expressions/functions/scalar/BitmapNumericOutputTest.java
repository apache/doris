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

import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnBE;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BitmapType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.proto.Types.PGenericType;
import org.apache.doris.proto.Types.PGenericType.TypeId;
import org.apache.doris.proto.Types.PValues;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

class BitmapNumericOutputTest {
    @Test
    void testExtremaTypesAndNullability() {
        for (boolean nullable : new boolean[] {false, true}) {
            SlotReference bitmap = new SlotReference("b", BitmapType.INSTANCE, nullable);
            Assertions.assertEquals(LargeIntType.INSTANCE, new BitmapMin(bitmap).getDataType());
            Assertions.assertEquals(LargeIntType.INSTANCE, new BitmapMax(bitmap).getDataType());
            Assertions.assertTrue(new BitmapMin(bitmap).nullable());
            Assertions.assertTrue(new BitmapMax(bitmap).nullable());
        }
    }

    @Test
    void testDecodeLargeIntExtrema() {
        PValues values = PValues.newBuilder()
                .setType(PGenericType.newBuilder().setId(TypeId.INT128))
                .addBytesValue(largeIntBytes(Long.MIN_VALUE))
                .addBytesValue(largeIntBytes(-1L))
                .build();
        List<Literal> actual = FoldConstantRuleOnBE.getResultExpression(LargeIntType.INSTANCE, values);
        Assertions.assertEquals(List.of(
                new LargeIntLiteral(new BigInteger("9223372036854775808")),
                new LargeIntLiteral(new BigInteger("18446744073709551615"))), actual);
    }

    @Test
    void testArrayTypesAndRoundTripSignature() {
        for (boolean nullable : new boolean[] {false, true}) {
            SlotReference bitmap = new SlotReference("b", BitmapType.INSTANCE, nullable);
            BitmapToArray exported = new BitmapToArray(bitmap);
            Assertions.assertEquals(ArrayType.of(LargeIntType.INSTANCE), exported.getDataType());
            Assertions.assertEquals(nullable, exported.nullable());
            BitmapFromArray roundTrip = new BitmapFromArray(exported);
            Assertions.assertEquals(ArrayType.of(LargeIntType.INSTANCE), roundTrip.getSignature().getArgType(0));
            Assertions.assertTrue(roundTrip.nullable());
        }
    }

    @Test
    void testDecodeLargeIntArray() {
        ArrayType type = ArrayType.of(LargeIntType.INSTANCE);
        PValues children = PValues.newBuilder()
                .setType(PGenericType.newBuilder().setId(TypeId.INT128))
                .addBytesValue(largeIntBytes(Long.MIN_VALUE))
                .addBytesValue(largeIntBytes(-1L))
                .build();
        // NULL and empty arrays still have physical offsets; only their null map differs.
        PValues values = PValues.newBuilder()
                .setType(PGenericType.newBuilder().setId(TypeId.LIST))
                .addChildElement(children)
                .addChildOffset(2).addChildOffset(2).addChildOffset(2)
                .setHasNull(true).addNullMap(false).addNullMap(false).addNullMap(true)
                .build();
        List<Literal> actual = FoldConstantRuleOnBE.getResultExpression(type, values);
        Assertions.assertEquals(List.of(
                new ArrayLiteral(List.of(
                        new LargeIntLiteral(new BigInteger("9223372036854775808")),
                        new LargeIntLiteral(new BigInteger("18446744073709551615"))), type),
                new ArrayLiteral(List.of(), type), new NullLiteral(type)), actual);
    }

    private static ByteString largeIntBytes(long lowBits) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
                .putLong(lowBits).putLong(0).array());
    }
}
