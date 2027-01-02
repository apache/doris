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

package org.apache.doris.nereids.trees.expressions.functions;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.AvgMap;
import org.apache.doris.nereids.trees.expressions.functions.agg.CountMap;
import org.apache.doris.nereids.trees.expressions.functions.agg.MapAggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.MaxMap;
import org.apache.doris.nereids.trees.expressions.functions.agg.MinMap;
import org.apache.doris.nereids.trees.expressions.functions.agg.SumMap;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.MapLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeV2Literal;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.TimeV2Type;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.types.coercion.FollowToAnyDataType;
import org.apache.doris.nereids.types.coercion.FollowToArgumentType;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class ComputeSignatureHelperTest {

    /////////////////////////////////////////
    // implementFollowToArgumentReturnType
    /////////////////////////////////////////

    @Test
    void testNoImplementFollowToArgumentReturnType() {
        FunctionSignature signature = FunctionSignature.ret(DoubleType.INSTANCE).args(IntegerType.INSTANCE);
        signature = ComputeSignatureHelper.implementFollowToArgumentReturnType(signature, Collections.emptyList());
        Assertions.assertTrue(signature.returnType instanceof DoubleType);
    }

    @Test
    void testArrayImplementFollowToArgumentReturnType() {
        FunctionSignature signature = FunctionSignature.ret(ArrayType.of(new FollowToArgumentType(0)))
                .args(IntegerType.INSTANCE);
        signature = ComputeSignatureHelper.implementFollowToArgumentReturnType(signature, Collections.emptyList());
        Assertions.assertTrue(signature.returnType instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.returnType).getItemType() instanceof IntegerType);
    }

    @Test
    void testMapImplementFollowToArgumentReturnType() {
        FunctionSignature signature = FunctionSignature.ret(MapType.of(
                new FollowToArgumentType(0), new FollowToArgumentType(1)))
                .args(IntegerType.INSTANCE, DoubleType.INSTANCE);
        signature = ComputeSignatureHelper.implementFollowToArgumentReturnType(signature, Collections.emptyList());
        Assertions.assertTrue(signature.returnType instanceof MapType);
        Assertions.assertTrue(((MapType) signature.returnType).getKeyType() instanceof IntegerType);
        Assertions.assertTrue(((MapType) signature.returnType).getValueType() instanceof DoubleType);
    }

    /////////////////////////////////////////
    // implementAnyDataTypeWithOutIndex
    /////////////////////////////////////////

    @Test
    void testNoImplementAnyDataTypeWithOutIndex() {
        FunctionSignature signature = FunctionSignature.ret(DoubleType.INSTANCE).args(IntegerType.INSTANCE);
        signature = ComputeSignatureHelper.implementAnyDataTypeWithOutIndex(signature, Collections.emptyList());
        Assertions.assertTrue(signature.returnType instanceof DoubleType);
    }

    @Test
    void testArraySigWithNullArgImplementAnyDataTypeWithOutIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(AnyDataType.INSTANCE_WITHOUT_INDEX));
        List<Expression> arguments = Lists.newArrayList(new NullLiteral());
        signature = ComputeSignatureHelper.implementAnyDataTypeWithOutIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(0)).getItemType() instanceof NullType);
    }

    @Test
    void testMapSigWithNullArgImplementAnyDataTypeWithOutIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(MapType.of(AnyDataType.INSTANCE_WITHOUT_INDEX, AnyDataType.INSTANCE_WITHOUT_INDEX));
        List<Expression> arguments = Lists.newArrayList(new NullLiteral());
        signature = ComputeSignatureHelper.implementAnyDataTypeWithOutIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getKeyType() instanceof NullType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getValueType() instanceof NullType);
    }

    @Test
    void testArrayImplementAnyDataTypeWithOutIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(AnyDataType.INSTANCE_WITHOUT_INDEX));
        List<Expression> arguments = Lists.newArrayList(new ArrayLiteral(Lists.newArrayList(new IntegerLiteral(0))));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithOutIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(0)).getItemType() instanceof IntegerType);
    }

    @Test
    void testMapImplementAnyDataTypeWithOutIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(MapType.of(AnyDataType.INSTANCE_WITHOUT_INDEX, AnyDataType.INSTANCE_WITHOUT_INDEX));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new IntegerLiteral(0), new BigIntLiteral(0));
        List<Expression> arguments = Lists.newArrayList(new MapLiteral(map));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithOutIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getKeyType() instanceof IntegerType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getValueType() instanceof BigIntType);
    }

    /////////////////////////////////////////
    // implementAnyDataTypeWithIndex
    /////////////////////////////////////////

    @Test
    void testNoImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(DoubleType.INSTANCE).args(IntegerType.INSTANCE);
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, Collections.emptyList());
        Assertions.assertTrue(signature.returnType instanceof DoubleType);
    }

    @Test
    void testArraySigWithNullArgImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0));
        List<Expression> arguments = Lists.newArrayList(
                new NullLiteral(),
                new BigIntLiteral(0));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(0)).getItemType() instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(1) instanceof BigIntType);
    }

    @Test
    void testMapSigWithNullArgImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(MapType.of(new AnyDataType(0), new AnyDataType(1)),
                        new AnyDataType(0), new AnyDataType(1));
        List<Expression> arguments = Lists.newArrayList(
                new NullLiteral(), new BigIntLiteral(0), new IntegerLiteral(0));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getKeyType() instanceof BigIntType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getValueType() instanceof IntegerType);
        Assertions.assertTrue(signature.getArgType(1) instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(2) instanceof IntegerType);
    }

    @Test
    void testArrayImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new IntegerLiteral(0))),
                new BigIntLiteral(0));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(0)).getItemType() instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(1) instanceof BigIntType);
    }

    @Test
    void testArrayTimestampNsWithExactDateTimeV2LiteralImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0));
        List<Expression> arguments = Lists.newArrayList(
                new SlotReference("values", ArrayType.of(TimeStampNsType.INSTANCE)),
                new DateTimeV2Literal(DateTimeV2Type.of(6), 2024, 1, 2, 3, 4, 5, 123456));

        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);

        Assertions.assertEquals(TimeStampNsType.INSTANCE,
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertEquals(TimeStampNsType.INSTANCE, signature.getArgType(1));
    }

    @Test
    void testDateTimeV2ArrayWithTimestampNsLiteralImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0));
        List<Expression> arguments = Lists.newArrayList(
                new SlotReference("values", ArrayType.of(DateTimeV2Type.of(6))),
                new TimeStampNsLiteral("2024-01-02 03:04:05.123456000"));

        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);

        Assertions.assertEquals(TimeStampNsType.INSTANCE,
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertEquals(TimeStampNsType.INSTANCE, signature.getArgType(1));
    }

    @Test
    void testTimestampNsAndDateTimeV2ColumnsUseTimestampNsIndexedAnyCommonType() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0));
        List<Expression> arguments = Lists.newArrayList(
                new SlotReference("values", ArrayType.of(TimeStampNsType.INSTANCE)),
                new SlotReference("value", DateTimeV2Type.of(6)));

        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);

        Assertions.assertEquals(TimeStampNsType.INSTANCE,
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertEquals(TimeStampNsType.INSTANCE, signature.getArgType(1));
    }

    @Test
    void testIndexedAnyMixedTemporalCommonTypeInBothModes() {
        boolean original = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            for (boolean newBehavior : new boolean[] {false, true}) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                for (DataType peer : List.of(DateV2Type.INSTANCE, DateTimeV2Type.MAX, TimeStampTzType.MAX)) {
                    FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                            .args(new AnyDataType(0), new AnyDataType(0));
                    FunctionSignature resolved = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature,
                            List.of(new SlotReference("ns", TimeStampNsType.INSTANCE), new SlotReference("peer", peer)));
                    Assertions.assertEquals(TimeStampNsType.INSTANCE, resolved.getArgType(0));
                    Assertions.assertEquals(TimeStampNsType.INSTANCE, resolved.getArgType(1));
                }
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = original;
        }
    }

    @Test
    void testIndexedAnyFailureReportsAllIncompatibleTypes() {
        boolean original = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            for (boolean newBehavior : new boolean[] {false, true}) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                        .args(new AnyDataType(0), new AnyDataType(0), new AnyDataType(0));
                List<Expression> arguments = List.of(new SlotReference("ns", TimeStampNsType.INSTANCE),
                        new SlotReference("date", DateV2Type.INSTANCE),
                        new SlotReference("map", MapType.of(StringType.INSTANCE, StringType.INSTANCE)));
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments));
                Assertions.assertEquals("Cannot find a common type for indexed ANY arguments: "
                        + List.of(TimeStampNsType.INSTANCE, DateV2Type.INSTANCE,
                                MapType.of(StringType.INSTANCE, StringType.INSTANCE)), error.getMessage());
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = original;
        }
    }

    @Test
    void testMapImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(MapType.of(new AnyDataType(0), new AnyDataType(1)),
                        new AnyDataType(0), new AnyDataType(1));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new IntegerLiteral(0), new BigIntLiteral(0));
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(map),
                new BigIntLiteral(0), new IntegerLiteral(0));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getKeyType() instanceof BigIntType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getValueType() instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(1) instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(2) instanceof BigIntType);
    }

    @Test
    void testArraySigWithNullArgWithFollowToAnyImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0),
                        ArrayType.of(new FollowToAnyDataType(0)));
        List<Expression> arguments = Lists.newArrayList(
                new NullLiteral(),
                new NullLiteral(),
                new ArrayLiteral(Lists.newArrayList(new SmallIntLiteral((byte) 0))));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(0)).getItemType() instanceof SmallIntType);
        Assertions.assertTrue(signature.getArgType(1) instanceof SmallIntType);
        Assertions.assertTrue(signature.getArgType(2) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(2)).getItemType() instanceof SmallIntType);
    }

    @Test
    void testMapSigWithNullArgWithFollowToAnyImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(MapType.of(new AnyDataType(0), new AnyDataType(1)),
                        new AnyDataType(0), new AnyDataType(1),
                        MapType.of(new FollowToAnyDataType(0), new FollowToAnyDataType(1)));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new BigIntLiteral(0), new IntegerLiteral(0));
        List<Expression> arguments = Lists.newArrayList(
                new NullLiteral(), new NullLiteral(), new NullLiteral(),
                new MapLiteral(map));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getKeyType() instanceof BigIntType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getValueType() instanceof IntegerType);
        Assertions.assertTrue(signature.getArgType(1) instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(2) instanceof IntegerType);
        Assertions.assertTrue(signature.getArgType(3) instanceof MapType);
        Assertions.assertTrue(((MapType) signature.getArgType(3)).getKeyType() instanceof BigIntType);
        Assertions.assertTrue(((MapType) signature.getArgType(3)).getValueType() instanceof IntegerType);
    }

    @Test
    void testArrayWithFollowToAnyImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0),
                        ArrayType.of(new FollowToAnyDataType(0)));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new IntegerLiteral(0))),
                new BigIntLiteral(0),
                new ArrayLiteral(Lists.newArrayList(new IntegerLiteral(0))));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(0)).getItemType() instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(1) instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(2) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(2)).getItemType() instanceof BigIntType);
    }

    @Test
    void testMapWithFollowToAnyImplementAnyDataTypeWithIndex() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .args(MapType.of(new AnyDataType(0), new AnyDataType(1)),
                        new AnyDataType(0), new AnyDataType(1),
                        MapType.of(new FollowToAnyDataType(0), new FollowToAnyDataType(1)));
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(ImmutableMap.of(new IntegerLiteral(0), new BigIntLiteral(0))),
                new BigIntLiteral(0), new IntegerLiteral(0),
                new MapLiteral(ImmutableMap.of(new IntegerLiteral(0), new BigIntLiteral(0))));
        signature = ComputeSignatureHelper.implementAnyDataTypeWithIndex(signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getKeyType() instanceof BigIntType);
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getValueType() instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(1) instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(2) instanceof BigIntType);
        Assertions.assertTrue(signature.getArgType(3) instanceof MapType);
        Assertions.assertTrue(((MapType) signature.getArgType(3)).getKeyType() instanceof BigIntType);
        Assertions.assertTrue(((MapType) signature.getArgType(3)).getValueType() instanceof BigIntType);
    }

    @Test
    void testNoNormalizeDecimalV2() {
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE).args();
        signature = ComputeSignatureHelper.normalizeDecimalV2(signature, Collections.emptyList());
        Assertions.assertEquals(IntegerType.INSTANCE, signature.returnType);
    }

    @Test
    void testNormalizeDecimalV2() {
        FunctionSignature signature = FunctionSignature.ret(DecimalV2Type.createDecimalV2Type(15, 3)).args();
        signature = ComputeSignatureHelper.normalizeDecimalV2(signature, Collections.emptyList());
        Assertions.assertEquals(DecimalV2Type.SYSTEM_DEFAULT, signature.returnType);
    }

    @Test
    void testArrayDecimalV3ComputePrecision() {
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(ArrayType.of(DecimalV3Type.WILDCARD),
                        ArrayType.of(DecimalV3Type.WILDCARD),
                        DecimalV3Type.WILDCARD,
                        IntegerType.INSTANCE,
                        ArrayType.of(IntegerType.INSTANCE));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(new BigDecimal("1.1234")))),
                new NullLiteral(),
                new DecimalV3Literal(new BigDecimal("123.123")),
                new IntegerLiteral(0),
                new ArrayLiteral(Lists.newArrayList(new IntegerLiteral(0))));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        // both ARRAY slots declare the same item type, so they share one decimal group
        // instead of being truncated to the wider type of all the decimal slots
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(5, 4),
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertTrue(signature.getArgType(1) instanceof ArrayType);
        // a NULL ARRAY argument has no item type of its own, so it takes the type of the
        // group it belongs to
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(5, 4),
                ((ArrayType) signature.getArgType(1)).getItemType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(7, 4),
                signature.getArgType(2));
        Assertions.assertTrue(signature.getArgType(4) instanceof ArrayType);
        Assertions.assertEquals(IntegerType.INSTANCE,
                ((ArrayType) signature.getArgType(4)).getItemType());
    }

    @Test
    void testMapDecimalV3ComputePrecision() {
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(DecimalV3Type.WILDCARD, DecimalV3Type.WILDCARD),
                        MapType.of(DecimalV3Type.WILDCARD, DecimalV3Type.WILDCARD),
                        DecimalV3Type.WILDCARD);
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(ImmutableMap.of(new DecimalV3Literal(new BigDecimal("1.1234")),
                        new DecimalV3Literal(new BigDecimal("12.12345")))),
                new NullLiteral(),
                new DecimalV3Literal(new BigDecimal("123.123")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        // key and value are independent decimal slots and keep their own precision/scale
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(5, 4),
                ((MapType) signature.getArgType(0)).getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(7, 5),
                ((MapType) signature.getArgType(0)).getValueType());
        Assertions.assertTrue(signature.getArgType(1) instanceof MapType);
        // a NULL MAP argument falls back to the wider type of the corresponding group
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(5, 4),
                ((MapType) signature.getArgType(1)).getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(7, 5),
                ((MapType) signature.getArgType(1)).getValueType());
        // non-MAP decimal slots keep the original behavior of using the wider type
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(8, 5),
                signature.getArgType(2));
    }

    @Test
    void testMapDecimalV3ComputePrecisionKeepKeyValueIndependent() {
        FunctionSignature signature = FunctionSignature.ret(ArrayType.of(DecimalV3Type.WILDCARD))
                .args(MapType.of(DecimalV3Type.WILDCARD, DecimalV3Type.WILDCARD));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DecimalV3Literal(new BigDecimal("12345678901234567890")),
                new DecimalV3Literal(new BigDecimal("0.125000000000000000")));
        List<Expression> arguments = Lists.newArrayList(new MapLiteral(map));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(20, 0),
                ((MapType) signature.getArgType(0)).getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(18, 18),
                ((MapType) signature.getArgType(0)).getValueType());
    }

    @Test
    void testMapAggregateDecimal256InputBounds() {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            DecimalV3Type keyType = DecimalV3Type.createDecimalV3Type(38, 0);
            for (int scale : List.of(0, 10, 50)) {
                DecimalV3Type valueType = DecimalV3Type.createDecimalV3TypeNotCheck256(76, scale);
                MapType storedType = MapType.of(keyType, valueType);
                SlotReference map = new SlotReference("m", storedType);
                for (boolean enableDecimal256 : List.of(false, true)) {
                    context.getSessionVariable().enableDecimal256 = enableDecimal256;
                    int precision = enableDecimal256 ? 76 : 38;
                    int inputScale = Math.min(scale, precision);
                    MapType argumentType = MapType.of(keyType,
                            DecimalV3Type.createDecimalV3Type(precision, inputScale));

                    for (MapAggregateFunction function : List.of(new SumMap(map), new AvgMap(map))) {
                        int resultScale = function instanceof AvgMap ? Math.max(inputScale, 4) : inputScale;
                        MapType resultType = MapType.of(keyType,
                                DecimalV3Type.createDecimalV3Type(precision, resultScale));
                        Assertions.assertEquals(argumentType, function.getSignature().getArgType(0));
                        Assertions.assertEquals(resultType, function.getSignature().returnType);

                        Expression coerced = TypeCoercionUtils.processBoundFunction(function);
                        Assertions.assertEquals(argumentType, coerced.child(0).getDataType());
                        Assertions.assertEquals(resultType, coerced.getDataType());
                        if (enableDecimal256) {
                            Assertions.assertEquals(map, coerced.child(0));
                        } else {
                            Assertions.assertEquals(new Cast(map, argumentType), coerced.child(0));
                        }
                    }

                    // Aggregates that do not widen their results retain the stored value type.
                    for (MapAggregateFunction function : List.of(new MinMap(map), new MaxMap(map), new CountMap(map))) {
                        Assertions.assertEquals(storedType, function.getSignature().getArgType(0));
                        Assertions.assertEquals(function instanceof CountMap
                                ? MapType.of(keyType, BigIntType.INSTANCE) : storedType,
                                function.getSignature().returnType);
                    }
                }
            }
        } finally {
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    void testVarArgMapDecimalV3ComputePrecision() {
        // a variadic MAP argument: the key leaves of all repeated arguments aggregate
        // while key and value stay independent instead of being merged into one wider type
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .varArgs(MapType.of(DecimalV3Type.WILDCARD, DecimalV3Type.WILDCARD));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DecimalV3Literal(new BigDecimal("12345678901234567890")),
                new DecimalV3Literal(new BigDecimal("0.125000000000000000")));
        List<Expression> arguments = Lists.newArrayList(new MapLiteral(map));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(20, 0),
                ((MapType) signature.getArgType(0)).getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(18, 18),
                ((MapType) signature.getArgType(0)).getValueType());
    }

    @Test
    void testTopLevelScalarDecimalGroupsKeepIndependent() {
        // Simulate the signature after Any/Follow resolution of map_agg(k, v): the key
        // and the value are independent top-level decimal slots (Any(0) and Any(1)) and
        // must keep their own precision/scale instead of being merged into one wider
        // type, otherwise the key (DECIMAL(38,0)) is widened to a scale that cannot hold
        // a 38-digit integral key and the value (DECIMAL(38,18)) is truncated before
        // aggregation.
        FunctionSignature signature = FunctionSignature.ret(DecimalV3Type.createDecimalV3Type(38, 0))
                .args(DecimalV3Type.createDecimalV3Type(38, 0),
                        DecimalV3Type.createDecimalV3Type(38, 18));
        List<Expression> arguments = Lists.newArrayList(
                new DecimalV3Literal(new BigDecimal("99999999999999999999999999999999999999")),
                new DecimalV3Literal(new BigDecimal("99999999999999999999.125000000000000000")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 0), signature.getArgType(0));
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 18), signature.getArgType(1));
    }

    @Test
    void testTopLevelScalarDecimalSameResolvedTypeMerges() {
        // top-level scalar slots resolved to the same type (e.g. the operands of
        // greatest/least after common-type resolution) form one logical group and are
        // promoted together to the wider type of the group
        FunctionSignature signature = FunctionSignature.ret(DecimalV3Type.createDecimalV3Type(7, 2))
                .args(DecimalV3Type.createDecimalV3Type(7, 2), DecimalV3Type.createDecimalV3Type(7, 2));
        List<Expression> arguments = Lists.newArrayList(
                new DecimalV3Literal(new BigDecimal("123.45")),
                new DecimalV3Literal(new BigDecimal("1234.5678")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(8, 4), signature.getArgType(0));
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(8, 4), signature.getArgType(1));
    }

    @Test
    void testFieldDecimalV3VarArgOneType() {
        // field declares varArgs(DECIMALV3, DECIMALV3): its fixed first operand and the
        // repeated tail are one comparison type and must be promoted to one type
        FunctionSignature signature = FunctionSignature.ret(IntegerType.INSTANCE)
                .varArgs(DecimalV3Type.WILDCARD, DecimalV3Type.WILDCARD);
        List<Expression> arguments = Lists.newArrayList(
                new DecimalV3Literal(new BigDecimal("1.20")),
                new DecimalV3Literal(new BigDecimal("1.200")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(4, 3), signature.getArgType(0));
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(4, 3), signature.getArgType(1));
    }

    @Test
    void testElementAtLinkedDecimalV3ComputePrecision() {
        // Simulate the signature after Any/Follow resolution of element_at: the MAP key
        // and the lookup slot are resolved to the same DECIMAL(9, 2), while the lookup
        // argument is a wider DECIMAL(10, 3). Both must be promoted to DECIMAL(10, 3)
        // so the BE compares columns of the same concrete decimal class.
        FunctionSignature signature = FunctionSignature.ret(DecimalV3Type.createDecimalV3Type(5, 2))
                .args(MapType.of(DecimalV3Type.createDecimalV3Type(9, 2),
                                DecimalV3Type.createDecimalV3Type(5, 2)),
                        DecimalV3Type.createDecimalV3Type(9, 2));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DecimalV3Literal(new BigDecimal("1234567.89")),
                new DecimalV3Literal(new BigDecimal("123.45")));
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(map),
                new DecimalV3Literal(new BigDecimal("1234567.891")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        // the MAP key and the linked lookup slot are promoted to one type
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3),
                ((MapType) signature.getArgType(0)).getKeyType());
        // the MAP value keeps its own type
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(5, 2),
                ((MapType) signature.getArgType(0)).getValueType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), signature.getArgType(1));
    }

    @Test
    void testElementAtNullLookupLinkedDecimalV3ComputePrecision() {
        // a NULL lookup must fall back to the MAP key group instead of the wider type of
        // an unrelated MAP leaf (the value), so it can still match the MAP key type
        FunctionSignature signature = FunctionSignature.ret(DecimalV3Type.createDecimalV3Type(18, 18))
                .args(MapType.of(DecimalV3Type.createDecimalV3Type(9, 2),
                                DecimalV3Type.createDecimalV3Type(18, 18)),
                        DecimalV3Type.createDecimalV3Type(9, 2));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DecimalV3Literal(new BigDecimal("1234567.89")),
                new DecimalV3Literal(new BigDecimal("0.000000000000000001")));
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(map),
                new NullLiteral());
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2),
                ((MapType) signature.getArgType(0)).getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(18, 18),
                ((MapType) signature.getArgType(0)).getValueType());
        // the NULL lookup keeps the MAP key type instead of the wider type
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2), signature.getArgType(1));
    }

    @Test
    void testMapContainsValueLinkedProbeKeepsValueGroup() {
        // map_contains_value(m, x): the MAP value is Any(0) and the probe x is Follow(0).
        // Any resolution widens both to DECIMAL(10,3), which also happens to equal the
        // independent MAP key type. The probe must still be linked to the value group by
        // the original Any/Follow index (not the resolved type), otherwise the value
        // regresses to DECIMAL(9,2) and the BE compares a Decimal32 value array with a
        // Decimal64 probe.
        FunctionSignature template = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(AnyDataType.INSTANCE_WITHOUT_INDEX, new AnyDataType(0)),
                        new FollowToAnyDataType(0));
        // resolved signature (after implementAnyDataTypeWithIndex)
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(DecimalV3Type.createDecimalV3Type(10, 3),
                                DecimalV3Type.createDecimalV3Type(10, 3)),
                        DecimalV3Type.createDecimalV3Type(10, 3));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DecimalV3Literal(new BigDecimal("1234567.890")),
                new DecimalV3Literal(new BigDecimal("12.34")));
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(map),
                new DecimalV3Literal(new BigDecimal("1234567.890")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        MapType mapType = (MapType) signature.getArgType(0);
        // the MAP key keeps DECIMAL(10,3)
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), mapType.getKeyType());
        // the MAP value is promoted together with the linked probe to DECIMAL(10,3)
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), mapType.getValueType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), signature.getArgType(1));
    }

    @Test
    void testMapContainsEntryLinkedScalarsKeepOwnGroups() {
        // map_contains_entry(m, k, v): the MAP key/value are Any(0)/Any(1) and k/v are
        // Follow(0)/Follow(1). After resolution the key and the value can both become
        // DECIMAL(10,3); k/v must still link to their own groups by the Any/Follow index
        // instead of the resolved type, otherwise the value regresses to DECIMAL(9,2)
        // while v stays DECIMAL(10,3).
        FunctionSignature template = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(new AnyDataType(0), new AnyDataType(1)),
                        new FollowToAnyDataType(0), new FollowToAnyDataType(1));
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(DecimalV3Type.createDecimalV3Type(10, 3),
                                DecimalV3Type.createDecimalV3Type(10, 3)),
                        DecimalV3Type.createDecimalV3Type(10, 3),
                        DecimalV3Type.createDecimalV3Type(10, 3));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DecimalV3Literal(new BigDecimal("1234567.890")),
                new DecimalV3Literal(new BigDecimal("12.34")));
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(map),
                new DecimalV3Literal(new BigDecimal("1234567.890")),
                new DecimalV3Literal(new BigDecimal("2345678.901")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        MapType mapType = (MapType) signature.getArgType(0);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), mapType.getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), mapType.getValueType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), signature.getArgType(1));
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), signature.getArgType(2));
    }

    @Test
    void testArrayPushFrontMapContainerSharesGroup() {
        // array_pushfront(ARRAY<Any(0)>, Any(0)) with ARRAY-of-MAP and MAP inputs: both
        // occurrences resolve to the same wider MAP. The container Any(0) identity must be
        // propagated into descendant-relative keys, otherwise the two MAP slots are keyed by
        // different absolute paths (array/key versus key) and regress to incompatible types.
        FunctionSignature template = FunctionSignature.ret(ArrayType.of(AnyDataType.INSTANCE_WITHOUT_INDEX))
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0));
        // resolved signature (after implementAnyDataTypeWithIndex)
        FunctionSignature signature = FunctionSignature.ret(
                        ArrayType.of(MapType.of(DecimalV3Type.createDecimalV3Type(10, 3),
                                DecimalV3Type.createDecimalV3Type(9, 2))))
                .args(ArrayType.of(MapType.of(DecimalV3Type.createDecimalV3Type(10, 3),
                                DecimalV3Type.createDecimalV3Type(9, 2))),
                        MapType.of(DecimalV3Type.createDecimalV3Type(10, 3),
                                DecimalV3Type.createDecimalV3Type(9, 2)));
        Map<Literal, Literal> arg0Map = Maps.newLinkedHashMap();
        arg0Map.put(new DecimalV3Literal(new BigDecimal("12.34")),
                new DecimalV3Literal(new BigDecimal("1.23")));
        Map<Literal, Literal> arg1Map = Maps.newLinkedHashMap();
        arg1Map.put(new DecimalV3Literal(new BigDecimal("1234567.890")),
                new DecimalV3Literal(new BigDecimal("12.34")));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new MapLiteral(arg0Map))),
                new MapLiteral(arg1Map));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        // both the ARRAY-of-MAP item and the MAP argument must be promoted to one type:
        // the key group widens DECIMAL(4,2) and DECIMAL(10,3) to DECIMAL(10,3), and the
        // value group widens DECIMAL(3,2) and DECIMAL(4,2) to DECIMAL(4,2)
        MapType itemMap = (MapType) ((ArrayType) signature.getArgType(0)).getItemType();
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), itemMap.getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(4, 2), itemMap.getValueType());
        MapType argMap = (MapType) signature.getArgType(1);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), argMap.getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(4, 2), argMap.getValueType());
    }

    @Test
    void testArrayContainsLinkedScalarSharesArrayGroup() {
        // array_contains(ARRAY<Any(0)>, Any(0)): the ARRAY item and the probe are one
        // logical group. A wider ARRAY<DECIMAL(27,9)> with a DECIMAL(9,3) probe must
        // promote both to DECIMAL(27,9) instead of keeping the array as Decimal128 while
        // regressing only the probe to Decimal32.
        FunctionSignature template = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0));
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(ArrayType.of(DecimalV3Type.createDecimalV3Type(27, 9)),
                        DecimalV3Type.createDecimalV3Type(27, 9));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(
                        new DecimalV3Literal(new BigDecimal("123456789012345678.123456789")))),
                new DecimalV3Literal(new BigDecimal("123456.789")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(27, 9),
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(27, 9), signature.getArgType(1));
    }

    @Test
    void testArraySortByIndependentArraySlots() {
        // array_sortby declares two independent INSTANCE_WITHOUT_INDEX ARRAY slots: the sort
        // keys must not widen the source (nor the source the keys), otherwise the source
        // values lose their low order digits before the BE returns them
        FunctionSignature template = FunctionSignature.ret(ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 38)))
                .args(ArrayType.of(AnyDataType.INSTANCE_WITHOUT_INDEX),
                        ArrayType.of(AnyDataType.INSTANCE_WITHOUT_INDEX));
        // resolved signature (after implementAnyDataTypeWithOutIndex): each slot keeps the
        // exact type of its own argument, the two item types differ in range and scale
        FunctionSignature signature = FunctionSignature.ret(
                        ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 38)))
                .args(ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 38)),
                        ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 32)));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(
                        new BigDecimal("0.12345678901234567890123456789012345678")))),
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(
                        new BigDecimal("123456.12345678901234567890123456789012")))));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        // neither slot may be promoted to the wider DECIMAL(38,32), which would truncate
        // the 38 scale source values
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 38),
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 32),
                ((ArrayType) signature.getArgType(1)).getItemType());
    }

    @Test
    void testArrayEnumerateUniqExpandedVarArgSlots() {
        // array_enumerate_uniq declares varArgs(ARRAY<INSTANCE_WITHOUT_INDEX>): the vararg is
        // expanded to one slot per argument and every occurrence is its own type variable, so
        // truncating them to one wider type could collapse distinct composite sort keys
        FunctionSignature template = FunctionSignature.ret(ArrayType.of(BigIntType.INSTANCE))
                .varArgs(ArrayType.of(AnyDataType.INSTANCE_WITHOUT_INDEX));
        FunctionSignature signature = FunctionSignature.ret(ArrayType.of(BigIntType.INSTANCE))
                .args(ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 38)),
                        ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 32)),
                        ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 32)));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(
                        new BigDecimal("0.12345678901234567890123456789012345678")))),
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(
                        new BigDecimal("123456.12345678901234567890123456789012")))),
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(
                        new BigDecimal("654321.12345678901234567890123456789012")))));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 38),
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 32),
                ((ArrayType) signature.getArgType(1)).getItemType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 32),
                ((ArrayType) signature.getArgType(2)).getItemType());
    }

    @Test
    void testCommonExactVarArgArrayAggregates() {
        // a common exact vararg ARRAY slot (declared with a wildcard instead of
        // INSTANCE_WITHOUT_INDEX) still aggregates all its expanded arguments
        FunctionSignature template = FunctionSignature.ret(BooleanType.INSTANCE)
                .varArgs(ArrayType.of(DecimalV3Type.WILDCARD));
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .varArgs(ArrayType.of(DecimalV3Type.WILDCARD));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(new BigDecimal("1.1234")))),
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(new BigDecimal("123.123")))));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(7, 4),
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(7, 4),
                ((ArrayType) signature.getArgType(1)).getItemType());
    }

    @Test
    void testIfCommonBranchTypeIsNotSplitIntoSlotGroups() {
        // if() resolves both branches and its return type to the common DECIMAL(10,3), so the
        // expected input types must stay common as well: narrowing the DECIMAL(9,2) branch
        // back to its own type would leave the signature asking for an ARRAY<DECIMAL(9,2)>
        // while the common return column is an ARRAY<DECIMAL(10,3)> (a Decimal32 nested
        // column inserted into a Decimal64 one on the BE).
        DataType commonType = DecimalV3Type.createDecimalV3Type(10, 3);
        FunctionSignature template = FunctionSignature.ret(ArrayType.of(commonType))
                .args(BooleanType.INSTANCE, ArrayType.of(commonType), ArrayType.of(commonType));
        List<Expression> arguments = Lists.newArrayList(
                BooleanLiteral.TRUE,
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(new BigDecimal("1234567.12")))),
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(new BigDecimal("1234567.123")))));
        FunctionSignature signature = ComputeSignatureHelper.computePrecision(
                new FakeComputeSignature(template), template, arguments);
        Assertions.assertEquals(ArrayType.of(commonType), signature.getArgType(1));
        Assertions.assertEquals(ArrayType.of(commonType), signature.getArgType(2));
        // the return type stays consistent with the expected input types
        Assertions.assertEquals(ArrayType.of(commonType), signature.returnType);
    }

    @Test
    void testArrayZipIndependentFixedSlotsKeepStructReturnConsistent() {
        // array_zip builds its signature and its Struct return type from the arguments, so
        // promoting one array to the wider type of the other would leave the return type
        // inconsistent with the expected input types
        DataType itemType0 = DecimalV3Type.createDecimalV3Type(38, 38);
        DataType itemType1 = DecimalV3Type.createDecimalV3Type(38, 32);
        StructType returnStruct = new StructType(Lists.newArrayList(
                new StructField("col1", itemType0, true, ""),
                new StructField("col2", itemType1, true, "")));
        FunctionSignature template = FunctionSignature.ret(ArrayType.of(returnStruct))
                .args(ArrayType.of(itemType0), ArrayType.of(itemType1));
        FunctionSignature signature = template;
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(
                        new BigDecimal("0.12345678901234567890123456789012345678")))),
                new ArrayLiteral(Lists.newArrayList(new DecimalV3Literal(
                        new BigDecimal("123456.12345678901234567890123456789012")))));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        Assertions.assertEquals(itemType0, ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertEquals(itemType1, ((ArrayType) signature.getArgType(1)).getItemType());
        // the Struct return type of array_zip stays consistent with the input types
        Assertions.assertEquals(ArrayType.of(returnStruct), signature.returnType);
    }

    @Test
    void testMapContainsValueNullMapLeafLinkedProbe() {
        // map_contains_value(map(k, NULL), p): the MAP value is Any(0) and the probe is
        // Follow(0), both resolved to DECIMAL(9,2), while the NULL MAP leaf itself carries
        // no promoted evidence. The idx:0 group must still be registered so the probe is
        // linked to the value group instead of the unrelated key making the wider type
        // DECIMAL(25,18), otherwise the MAP value is emitted as Decimal128 but the probe
        // as Decimal32.
        FunctionSignature template = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(AnyDataType.INSTANCE_WITHOUT_INDEX, new AnyDataType(0)),
                        new FollowToAnyDataType(0));
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(DecimalV3Type.createDecimalV3Type(18, 18),
                                DecimalV3Type.createDecimalV3Type(9, 2)),
                        DecimalV3Type.createDecimalV3Type(9, 2));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DecimalV3Literal(new BigDecimal("0.000000000000000001")), new NullLiteral());
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(map),
                new DecimalV3Literal(new BigDecimal("1234567.89")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        MapType mapType = (MapType) signature.getArgType(0);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(18, 18), mapType.getKeyType());
        // the NULL value leaf keeps the type of the linked probe instead of the wider key
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2), mapType.getValueType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2), signature.getArgType(1));
    }

    @Test
    void testMapContainsKeyNullMapLeafLinkedProbe() {
        // symmetric to the value case: map_contains_key(map(NULL, v), p) must link the
        // probe to the NULL key group by the Any(0)/Follow(0) identity
        FunctionSignature template = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(new AnyDataType(0), AnyDataType.INSTANCE_WITHOUT_INDEX),
                        new FollowToAnyDataType(0));
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(DecimalV3Type.createDecimalV3Type(9, 2),
                                DecimalV3Type.createDecimalV3Type(18, 18)),
                        DecimalV3Type.createDecimalV3Type(9, 2));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new NullLiteral(), new DecimalV3Literal(new BigDecimal("0.000000000000000001")));
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(map),
                new DecimalV3Literal(new BigDecimal("1234567.89")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        MapType mapType = (MapType) signature.getArgType(0);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2), mapType.getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(18, 18), mapType.getValueType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2), signature.getArgType(1));
    }

    @Test
    void testArrayPushFrontArrayOfMapContainerSharesGroup() {
        // array_pushfront(ARRAY<Any(0)>, Any(0)) with ARRAY-of-ARRAY-of-MAP and ARRAY-of-MAP
        // inputs: the inner ARRAY is paired with template Any(0), so the container identity
        // must be propagated through ARRAY recursion or the two MAP slots are keyed by
        // different absolute paths (array/array/key versus array/key).
        FunctionSignature template = FunctionSignature.ret(ArrayType.of(AnyDataType.INSTANCE_WITHOUT_INDEX))
                .args(ArrayType.of(new AnyDataType(0)), new AnyDataType(0));
        FunctionSignature signature = FunctionSignature.ret(
                        ArrayType.of(ArrayType.of(MapType.of(DecimalV3Type.createDecimalV3Type(10, 3),
                                DecimalV3Type.createDecimalV3Type(9, 2)))))
                .args(ArrayType.of(ArrayType.of(MapType.of(DecimalV3Type.createDecimalV3Type(10, 3),
                                DecimalV3Type.createDecimalV3Type(9, 2)))),
                        ArrayType.of(MapType.of(DecimalV3Type.createDecimalV3Type(10, 3),
                                DecimalV3Type.createDecimalV3Type(9, 2))));
        Map<Literal, Literal> arg0InnerMap = Maps.newLinkedHashMap();
        arg0InnerMap.put(new DecimalV3Literal(new BigDecimal("12.34")),
                new DecimalV3Literal(new BigDecimal("1.23")));
        Map<Literal, Literal> arg1Map = Maps.newLinkedHashMap();
        arg1Map.put(new DecimalV3Literal(new BigDecimal("1234567.890")),
                new DecimalV3Literal(new BigDecimal("1234567.89")));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(
                        new ArrayLiteral(Lists.newArrayList(new MapLiteral(arg0InnerMap))))),
                new ArrayLiteral(Lists.newArrayList(new MapLiteral(arg1Map))));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(template), signature, arguments);
        // the nested MAP leaves of both arguments must be promoted to one type
        MapType arg0Inner = (MapType) ((ArrayType) ((ArrayType) signature.getArgType(0)).getItemType()).getItemType();
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), arg0Inner.getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2), arg0Inner.getValueType());
        MapType arg1Inner = (MapType) ((ArrayType) signature.getArgType(1)).getItemType();
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), arg1Inner.getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2), arg1Inner.getValueType());
    }

    @Test
    void testMapNestedArrayDecimalV3ComputePrecision() {
        // the item of an ARRAY nested in a MAP value keeps its own precision/scale
        // instead of being merged with the MAP key into the global wider type, otherwise
        // expectedInputTypes() inserts a lossy cast before map_values() executes
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(DecimalV3Type.WILDCARD, ArrayType.of(DecimalV3Type.WILDCARD)));
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DecimalV3Literal(new BigDecimal("12345678901234567890123456789012345678")),
                new ArrayLiteral(Lists.newArrayList(
                        new DecimalV3Literal(new BigDecimal("0.123456789012345678")))));
        List<Expression> arguments = Lists.newArrayList(new MapLiteral(map));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        MapType mapType = (MapType) signature.getArgType(0);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 0), mapType.getKeyType());
        Assertions.assertTrue(mapType.getValueType() instanceof ArrayType);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(18, 18),
                ((ArrayType) mapType.getValueType()).getItemType());
    }

    @Test
    void testNestedMapDecimalV3ComputePrecision() {
        // the key/value of a MAP nested in a MAP value keep their own groups instead of
        // being merged with the outer MAP leaves
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(DecimalV3Type.WILDCARD,
                        MapType.of(DecimalV3Type.WILDCARD, DecimalV3Type.WILDCARD)));
        Map<Literal, Literal> inner = Maps.newLinkedHashMap();
        inner.put(new DecimalV3Literal(new BigDecimal("12.34")),
                new DecimalV3Literal(new BigDecimal("123.456")));
        Map<Literal, Literal> outer = Maps.newLinkedHashMap();
        outer.put(new DecimalV3Literal(new BigDecimal("12345678901234567890")), new MapLiteral(inner));
        List<Expression> arguments = Lists.newArrayList(new MapLiteral(outer));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        MapType outerType = (MapType) signature.getArgType(0);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(20, 0), outerType.getKeyType());
        Assertions.assertTrue(outerType.getValueType() instanceof MapType);
        MapType innerType = (MapType) outerType.getValueType();
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(4, 2), innerType.getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(6, 3), innerType.getValueType());
    }

    @Test
    void testNestedMapLinkedScalarDoesNotPromoteInnerKey() {
        // a scalar linked with the outer MAP key must not promote an unrelated inner key
        // that happens to share the same resolved type
        FunctionSignature signature = FunctionSignature.ret(DecimalV3Type.createDecimalV3Type(5, 2))
                .args(MapType.of(DecimalV3Type.createDecimalV3Type(9, 2),
                                MapType.of(DecimalV3Type.createDecimalV3Type(9, 2),
                                        DecimalV3Type.createDecimalV3Type(5, 2))),
                        DecimalV3Type.createDecimalV3Type(9, 2));
        Map<Literal, Literal> inner = Maps.newLinkedHashMap();
        inner.put(new DecimalV3Literal(new BigDecimal("1234567.89")),
                new DecimalV3Literal(new BigDecimal("123.45")));
        Map<Literal, Literal> outer = Maps.newLinkedHashMap();
        outer.put(new DecimalV3Literal(new BigDecimal("1234567.89")), new MapLiteral(inner));
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(outer),
                new DecimalV3Literal(new BigDecimal("1234567.891")));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        MapType outerType = (MapType) signature.getArgType(0);
        // the outer key is promoted together with the linked lookup slot
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), outerType.getKeyType());
        Assertions.assertTrue(outerType.getValueType() instanceof MapType);
        MapType innerType = (MapType) outerType.getValueType();
        // the inner key with the same resolved type is NOT promoted by the outer lookup
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(9, 2), innerType.getKeyType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(5, 2), innerType.getValueType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 3), signature.getArgType(1));
    }

    @Test
    void testArrayDateTimeV2ComputePrecision() {
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(ArrayType.of(DateTimeV2Type.SYSTEM_DEFAULT),
                        ArrayType.of(DateTimeV2Type.SYSTEM_DEFAULT),
                        DateTimeV2Type.SYSTEM_DEFAULT,
                        IntegerType.INSTANCE,
                        ArrayType.of(IntegerType.INSTANCE));
        List<Expression> arguments = Lists.newArrayList(
                new ArrayLiteral(Lists.newArrayList(new DateTimeV2Literal("2020-02-02 00:00:00.123"))),
                new NullLiteral(),
                new DateTimeV2Literal("2020-02-02 00:00:00.12"),
                new IntegerLiteral(0),
                new ArrayLiteral(Lists.newArrayList(new IntegerLiteral(0))));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        Assertions.assertEquals(DateTimeV2Type.of(3),
                ((ArrayType) signature.getArgType(0)).getItemType());
        Assertions.assertTrue(signature.getArgType(1) instanceof ArrayType);
        Assertions.assertEquals(DateTimeV2Type.of(3),
                ((ArrayType) signature.getArgType(1)).getItemType());
        Assertions.assertEquals(DateTimeV2Type.of(3),
                signature.getArgType(2));
        Assertions.assertTrue(signature.getArgType(4) instanceof ArrayType);
        Assertions.assertEquals(IntegerType.INSTANCE,
                ((ArrayType) signature.getArgType(4)).getItemType());
    }

    @Test
    void testMapDateTimeV2ComputePrecision() {
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE)
                .args(MapType.of(DateTimeV2Type.SYSTEM_DEFAULT, DateTimeV2Type.SYSTEM_DEFAULT),
                        MapType.of(DateTimeV2Type.SYSTEM_DEFAULT, DateTimeV2Type.SYSTEM_DEFAULT),
                        DateTimeV2Type.SYSTEM_DEFAULT);
        List<Expression> arguments = Lists.newArrayList(
                new MapLiteral(ImmutableMap.of(new DateTimeV2Literal("2020-02-02 00:00:00.123"),
                        new DateTimeV2Literal("2020-02-02 00:00:00.12"))),
                new NullLiteral(),
                new DateTimeV2Literal("2020-02-02 00:00:00.1234"));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);
        Assertions.assertInstanceOf(MapType.class, signature.getArgType(0));
        Assertions.assertEquals(DateTimeV2Type.of(4),
                ((MapType) signature.getArgType(0)).getKeyType());
        Assertions.assertEquals(DateTimeV2Type.of(4),
                ((MapType) signature.getArgType(0)).getValueType());
        Assertions.assertInstanceOf(MapType.class, signature.getArgType(1));
        Assertions.assertEquals(DateTimeV2Type.of(4),
                ((MapType) signature.getArgType(1)).getKeyType());
        Assertions.assertEquals(DateTimeV2Type.of(4),
                ((MapType) signature.getArgType(1)).getValueType());
        Assertions.assertEquals(DateTimeV2Type.of(4),
                signature.getArgType(2));
    }

    @Test
    void testTimeV2PrecisionPromotion() {
        FunctionSignature signature = FunctionSignature.ret(BooleanType.INSTANCE).args(TimeV2Type.SYSTEM_DEFAULT,
                        TimeV2Type.SYSTEM_DEFAULT, TimeV2Type.SYSTEM_DEFAULT);
        List<Expression> arguments = Lists.newArrayList(new TimeV2Literal("12:34:56.12"),
                        new TimeV2Literal("12:34:56.123"), new TimeV2Literal("12:34:56.1"));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);

        // All arguments should be promoted to the highest precision (3)
        Assertions.assertEquals(TimeV2Type.of(3), signature.getArgType(0));
        Assertions.assertEquals(TimeV2Type.of(3), signature.getArgType(1));
        Assertions.assertEquals(TimeV2Type.of(3), signature.getArgType(2));
    }

    @Test
    void testMixedDateTimeV2AndTimeV2PrecisionPromotion() {
        FunctionSignature signature = FunctionSignature.ret(DateTimeV2Type.SYSTEM_DEFAULT).args(
                        DateTimeV2Type.SYSTEM_DEFAULT, TimeV2Type.SYSTEM_DEFAULT, DateTimeV2Type.SYSTEM_DEFAULT);
        List<Expression> arguments = Lists.newArrayList(new DateTimeV2Literal("2020-02-02 00:00:00.12"),
                        new TimeV2Literal("12:34:56.123"), new DateTimeV2Literal("2020-02-02 00:00:00.1"));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);

        // All arguments should be promoted to the highest precision (3)
        Assertions.assertEquals(DateTimeV2Type.of(3), signature.getArgType(0));
        Assertions.assertEquals(TimeV2Type.of(3), signature.getArgType(1));
        Assertions.assertEquals(DateTimeV2Type.of(3), signature.getArgType(2));
        // Return type should also be promoted to precision 3
        Assertions.assertEquals(DateTimeV2Type.of(3), signature.returnType);
    }

    @Test
    void testNestedTimeV2PrecisionPromotion() {
        FunctionSignature signature = FunctionSignature.ret(ArrayType.of(TimeV2Type.SYSTEM_DEFAULT)).args(
                        ArrayType.of(TimeV2Type.SYSTEM_DEFAULT),
                        MapType.of(IntegerType.INSTANCE, TimeV2Type.SYSTEM_DEFAULT), TimeV2Type.SYSTEM_DEFAULT);
        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new IntegerLiteral(1), new TimeV2Literal("12:34:56.1234"));
        List<Expression> arguments = Lists.newArrayList(
                        new ArrayLiteral(Lists.newArrayList(new TimeV2Literal("12:34:56.12"))),
                        new MapLiteral(map), new TimeV2Literal("12:34:56.123"));
        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);

        // Check array argument (precision should be 4 from the map value)
        Assertions.assertTrue(signature.getArgType(0) instanceof ArrayType);
        Assertions.assertEquals(TimeV2Type.of(4), ((ArrayType) signature.getArgType(0)).getItemType());

        // Check map argument
        Assertions.assertTrue(signature.getArgType(1) instanceof MapType);
        Assertions.assertEquals(IntegerType.INSTANCE, ((MapType) signature.getArgType(1)).getKeyType());
        Assertions.assertEquals(TimeV2Type.of(4), ((MapType) signature.getArgType(1)).getValueType());

        // Check scalar argument
        Assertions.assertEquals(TimeV2Type.of(4), signature.getArgType(2));

        // Check return type
        Assertions.assertTrue(signature.returnType instanceof ArrayType);
        Assertions.assertEquals(TimeV2Type.of(4), ((ArrayType) signature.returnType).getItemType());
    }

    @Test
    void testComplexNestedMixedTimePrecisionPromotion() {
        // Create a complex nested structure with both DateTimeV2 and TimeV2 types
        FunctionSignature signature = FunctionSignature
                        .ret(MapType.of(DateTimeV2Type.SYSTEM_DEFAULT, ArrayType.of(TimeV2Type.SYSTEM_DEFAULT)))
                        .args(MapType.of(DateTimeV2Type.SYSTEM_DEFAULT, ArrayType.of(TimeV2Type.SYSTEM_DEFAULT)),
                                        ArrayType.of(MapType.of(TimeV2Type.SYSTEM_DEFAULT,
                                                        DateTimeV2Type.SYSTEM_DEFAULT)),
                                        DateTimeV2Type.SYSTEM_DEFAULT);

        Map<Literal, Literal> map = Maps.newLinkedHashMap();
        map.put(new DateTimeV2Literal("2020-02-02 00:00:00.12"),
                        new ArrayLiteral(Lists.newArrayList(new TimeV2Literal("12:34:56.1"))));
        Map<Literal, Literal> map2 = Maps.newLinkedHashMap();
        map2.put(new TimeV2Literal("12:34:56.123"), new DateTimeV2Literal("2020-02-02 00:00:00"));
        // Create complex arguments with different precisions
        List<Expression> arguments = Lists.newArrayList(
                        // Map(DateTimeV2(2) -> Array(TimeV2(1)))
                        new MapLiteral(map),
                        // Array(Map(TimeV2(3) -> DateTimeV2(0)))
                        new ArrayLiteral(Lists.newArrayList(new MapLiteral(map2))),
                        // DateTimeV2(4)
                        new DateTimeV2Literal("2020-02-02 00:00:00.1234"));

        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);

        // All time types should be promoted to precision 4

        // Check first argument: Map(DateTimeV2 -> Array(TimeV2))
        Assertions.assertTrue(signature.getArgType(0) instanceof MapType);
        Assertions.assertEquals(DateTimeV2Type.of(4), ((MapType) signature.getArgType(0)).getKeyType());
        Assertions.assertTrue(((MapType) signature.getArgType(0)).getValueType() instanceof ArrayType);
        Assertions.assertEquals(TimeV2Type.of(4),
                        ((ArrayType) ((MapType) signature.getArgType(0)).getValueType()).getItemType());

        // Check second argument: Array(Map(TimeV2 -> DateTimeV2))
        Assertions.assertTrue(signature.getArgType(1) instanceof ArrayType);
        Assertions.assertTrue(((ArrayType) signature.getArgType(1)).getItemType() instanceof MapType);
        Assertions.assertEquals(TimeV2Type.of(4),
                        ((MapType) ((ArrayType) signature.getArgType(1)).getItemType()).getKeyType());
        Assertions.assertEquals(DateTimeV2Type.of(4),
                        ((MapType) ((ArrayType) signature.getArgType(1)).getItemType()).getValueType());

        // Check third argument: DateTimeV2
        Assertions.assertEquals(DateTimeV2Type.of(4), signature.getArgType(2));

        // Check return type: Map(DateTimeV2 -> Array(TimeV2))
        Assertions.assertTrue(signature.returnType instanceof MapType);
        Assertions.assertEquals(DateTimeV2Type.of(4), ((MapType) signature.returnType).getKeyType());
        Assertions.assertTrue(((MapType) signature.returnType).getValueType() instanceof ArrayType);
        Assertions.assertEquals(TimeV2Type.of(4),
                        ((ArrayType) ((MapType) signature.returnType).getValueType()).getItemType());
    }

    @Test
    void testNestedTimestampPrecisionPromotionPreservesFixedScale() {
        DataType zonedTimes = MapType.of(TimeStampTzType.SYSTEM_DEFAULT, ArrayType.of(TimeV2Type.SYSTEM_DEFAULT));
        DataType datetimes = ArrayType.of(MapType.of(DateTimeV2Type.SYSTEM_DEFAULT, TimeStampNsType.INSTANCE));
        FunctionSignature signature = FunctionSignature.ret(datetimes).args(zonedTimes, datetimes, zonedTimes);
        List<Expression> arguments = List.of(
                new SlotReference("zoned_times", MapType.of(TimeStampTzType.of(4), ArrayType.of(TimeV2Type.of(2)))),
                new SlotReference("datetimes", ArrayType.of(MapType.of(DateTimeV2Type.of(3), TimeStampNsType.INSTANCE))),
                new NullLiteral());

        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);

        DataType promotedZonedTimes = MapType.of(TimeStampTzType.of(4), ArrayType.of(TimeV2Type.of(4)));
        DataType promotedDatetimes = ArrayType.of(MapType.of(DateTimeV2Type.of(4), TimeStampNsType.INSTANCE));
        Assertions.assertEquals(List.of(promotedZonedTimes, promotedDatetimes, promotedZonedTimes),
                signature.argumentsTypes);
        Assertions.assertEquals(promotedDatetimes, signature.returnType);
    }

    @Test
    void testMixedTemporalStringPrecisionPromotion() {
        FunctionSignature signature = FunctionSignature.ret(TimeStampTzType.SYSTEM_DEFAULT).args(
                DateTimeV2Type.SYSTEM_DEFAULT, TimeV2Type.SYSTEM_DEFAULT, TimeStampTzType.SYSTEM_DEFAULT);
        List<Expression> arguments = List.of(new StringLiteral("2024-01-02 03:04:05.12"),
                new StringLiteral("12:34:56.1234"), new StringLiteral("2024-01-02 03:04:05.123"));

        signature = ComputeSignatureHelper.computePrecision(new FakeComputeSignature(), signature, arguments);

        Assertions.assertEquals(List.of(DateTimeV2Type.of(4), TimeV2Type.of(4), TimeStampTzType.of(4)),
                signature.argumentsTypes);
        Assertions.assertEquals(TimeStampTzType.of(4), signature.returnType);
    }

    @Test
    void testDateV1AndDateTimeV1TypeConversion() {
        // Test DateType -> DateV2Type conversion with implementAnyDataTypeWithOutIndex
        FunctionSignature dateSignature = FunctionSignature.ret(DateType.INSTANCE).args(DateType.INSTANCE);
        List<Expression> dateArguments = Lists.newArrayList(new DateLiteral("2023-01-01"));

        dateSignature = ComputeSignatureHelper.implementAnyDataTypeWithOutIndex(dateSignature, dateArguments);

        // Verify that DateType is converted to DateV2Type
        Assertions.assertTrue(dateSignature.argumentsTypes.get(0) instanceof DateV2Type);

        // Test DateTimeType -> DateTimeV2Type conversion with implementAnyDataTypeWithOutIndex
        FunctionSignature dateTimeSignature = FunctionSignature.ret(DateTimeType.INSTANCE)
                .args(DateTimeType.INSTANCE);
        List<Expression> dateTimeArguments = Lists.newArrayList(new DateTimeLiteral("2023-01-01 12:00:00"));

        dateTimeSignature = ComputeSignatureHelper.implementAnyDataTypeWithOutIndex(dateTimeSignature,
                dateTimeArguments);

        // Verify that DateTimeType is converted to DateTimeV2Type
        Assertions.assertTrue(dateTimeSignature.argumentsTypes.get(0) instanceof DateTimeV2Type);

        // Also test with implementAnyDataTypeWithIndex
        FunctionSignature dateSignatureWithIndex = FunctionSignature.ret(DateType.INSTANCE).args(DateType.INSTANCE);
        dateSignatureWithIndex = ComputeSignatureHelper.implementAnyDataTypeWithIndex(dateSignatureWithIndex,
                dateArguments);
        Assertions.assertTrue(dateSignatureWithIndex.argumentsTypes.get(0) instanceof DateV2Type);

        FunctionSignature dateTimeSignatureWithIndex = FunctionSignature.ret(DateTimeType.INSTANCE)
                .args(DateTimeType.INSTANCE);
        dateTimeSignatureWithIndex = ComputeSignatureHelper
                .implementAnyDataTypeWithIndex(dateTimeSignatureWithIndex, dateTimeArguments);
        Assertions.assertTrue(dateTimeSignatureWithIndex.argumentsTypes.get(0) instanceof DateTimeV2Type);
    }

    private static class FakeComputeSignature implements ComputeSignature {
        private final FunctionSignature template;

        FakeComputeSignature() {
            this(null);
        }

        FakeComputeSignature(FunctionSignature template) {
            this.template = template;
        }

        @Override
        public List<Expression> children() {
            return null;
        }

        @Override
        public Expression child(int index) {
            return null;
        }

        @Override
        public int arity() {
            return 0;
        }

        @Override
        public <T> Optional<T> getMutableState(String key) {
            return Optional.empty();
        }

        @Override
        public void setMutableState(String key, Object value) {

        }

        @Override
        public Expression withChildren(List<Expression> children) {
            return null;
        }

        @Override
        public List<FunctionSignature> getSignatures() {
            return template == null ? null : ImmutableList.of(template);
        }

        @Override
        public FunctionSignature getSignature() {
            return null;
        }

        @Override
        public FunctionSignature searchSignature(List<FunctionSignature> signatures) {
            return null;
        }

        @Override
        public boolean nullable() {
            return false;
        }
    }
}
