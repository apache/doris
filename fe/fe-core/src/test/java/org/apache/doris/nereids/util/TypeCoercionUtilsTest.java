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

package org.apache.doris.nereids.util;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.rules.expression.check.CheckCast;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.BinaryArithmetic;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.Mod;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum0;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Greatest;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.JsonArray;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NullIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ToJson;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.CharLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StructLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BitmapType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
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
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.types.coercion.IntegralType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

public class TypeCoercionUtilsTest {
    @Test
    public void testTimestampTzComparisonPreservesScaleInBothModes() {
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            for (boolean newBehavior : ImmutableList.of(false, true)) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                for (int leftScale = 0; leftScale <= TimeStampTzType.MAX_SCALE; leftScale++) {
                    for (int rightScale = 0; rightScale <= TimeStampTzType.MAX_SCALE; rightScale++) {
                        SlotReference left = new SlotReference("left", TimeStampTzType.of(leftScale));
                        SlotReference right = new SlotReference("right", TimeStampTzType.of(rightScale));
                        TimeStampTzType commonType = TimeStampTzType.of(Math.max(leftScale, rightScale));
                        for (ComparisonPredicate comparison : ImmutableList.of(
                                new EqualTo(left, right), new NullSafeEqual(left, right),
                                new LessThan(left, right), new LessThanEqual(left, right),
                                new GreaterThan(left, right), new GreaterThanEqual(left, right))) {
                            Expression normalized = TypeCoercionUtils.processComparisonPredicate(comparison);
                            Assertions.assertEquals(commonType, normalized.child(0).getDataType());
                            Assertions.assertEquals(commonType, normalized.child(1).getDataType());
                        }
                        Expression in = TypeCoercionUtils.processInPredicate(
                                new InPredicate(left, ImmutableList.of(right)));
                        Assertions.assertEquals(commonType, in.child(0).getDataType());
                        Assertions.assertEquals(commonType, in.child(1).getDataType());
                    }
                }
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
        }
    }

    @Test
    public void testTimestampTzStringComparisonPreservesScaleInBothModes() {
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            for (boolean newBehavior : ImmutableList.of(false, true)) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                SlotReference timestampTz = new SlotReference("ts_tz", TimeStampTzType.MAX);
                for (String value : ImmutableList.of(
                        "0000-01-01 00:00:00 +00:00", "0000-01-01 00:00:00.000001 +00:00",
                        "2023-08-08 20:20:20.123 +00:00", "2023-08-09 04:20:20 +08:00",
                        "9999-12-31 23:59:59 +00:00", "9999-12-31 23:59:59.999999 +00:00")) {
                    EqualTo comparison = new EqualTo(timestampTz, new StringLiteral(value));
                    for (ComparisonPredicate ordered : ImmutableList.of(comparison, comparison.commute())) {
                        Expression normalized = TypeCoercionUtils.processComparisonPredicate(ordered);
                        Assertions.assertEquals(TimeStampTzType.MAX, normalized.child(0).getDataType());
                        Assertions.assertEquals(TimeStampTzType.MAX, normalized.child(1).getDataType());
                        Assertions.assertSame(timestampTz, normalized.child(ordered.left() == timestampTz ? 0 : 1));
                    }
                }
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
        }
    }

    @Test
    public void testReplaceDateTimeV2WithMaxKeepsTimestampNsIndependent() {
        Assertions.assertEquals(DateTimeV2Type.MAX,
                TypeCoercionUtils.replaceDateTimeV2WithMax(DateTimeV2Type.of(3)));
        Assertions.assertSame(TimeStampNsType.INSTANCE,
                TypeCoercionUtils.replaceDateTimeV2WithMax(TimeStampNsType.INSTANCE));
        Assertions.assertEquals(ArrayType.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.replaceDateTimeV2WithMax(ArrayType.of(TimeStampNsType.INSTANCE)));
    }

    @Test
    public void testVariantWiderTypeKeepsTimestampNsPrecision() {
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.findWiderTypeForTwo(
                        VariantType.INSTANCE, TimeStampNsType.INSTANCE, false, false));
        Assertions.assertEquals(Optional.of(ArrayType.of(TimeStampNsType.INSTANCE)),
                TypeCoercionUtils.findWiderTypeForTwo(
                        VariantType.INSTANCE, ArrayType.of(TimeStampNsType.INSTANCE), false, false));

        StructType mixedDateLikeType = new StructType(ImmutableList.of(
                new StructField("ts", TimeStampNsType.INSTANCE, false, ""),
                new StructField("date", DateV2Type.INSTANCE, true, "")));
        StructType normalizedMixedDateLikeType = new StructType(ImmutableList.of(
                new StructField("ts", TimeStampNsType.INSTANCE, false, ""),
                new StructField("date", DateTimeV2Type.MAX, true, "")));
        Assertions.assertEquals(Optional.of(normalizedMixedDateLikeType),
                TypeCoercionUtils.findWiderTypeForTwo(
                        VariantType.INSTANCE, mixedDateLikeType, false, false));
    }

    @Test
    public void testTimestampNsIsNotInDateTimeV2PrecisionFamily() {
        Assertions.assertFalse(TypeCoercionUtils.hasDateTimeV2Type(TimeStampNsType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasDateTimeV2Type(
                ArrayType.of(TimeStampNsType.INSTANCE)));
        Assertions.assertTrue(TypeCoercionUtils.hasDateTimeV2Type(DateTimeV2Type.MAX));
    }

    @Test
    public void testTimestampNsCommonType() {
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.findWiderTypeForTwo(
                        TimeStampNsType.INSTANCE, StringType.INSTANCE, false, false));
        Assertions.assertEquals(Optional.of(StringType.INSTANCE),
                TypeCoercionUtils.findWiderTypeForTwo(
                        TimeStampNsType.INSTANCE, StringType.INSTANCE, false, true));
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE), TypeCoercionUtils.findWiderTypeForTwo(
                TimeStampNsType.INSTANCE, DateTimeV2Type.MAX, false, false));
        for (DataType widerDateLikeType : ImmutableList.of(DateType.INSTANCE, DateV2Type.INSTANCE)) {
            Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE), TypeCoercionUtils.findWiderTypeForTwo(
                    widerDateLikeType, TimeStampNsType.INSTANCE, false, false));
        }
        for (DataType compatibleDateTimeType : ImmutableList.of(DateTimeType.INSTANCE, TimeStampTzType.MAX)) {
            Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE), TypeCoercionUtils.findWiderTypeForTwo(
                    compatibleDateTimeType, TimeStampNsType.INSTANCE, false, false));
        }
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE), TypeCoercionUtils.findWiderTypeForTwo(
                TimeStampNsType.INSTANCE, DecimalV2Type.SYSTEM_DEFAULT, false, false));

        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.implicitCast(StringType.INSTANCE, TimeStampNsType.INSTANCE));
        Assertions.assertEquals(Optional.of(StringType.INSTANCE),
                TypeCoercionUtils.implicitCast(TimeStampNsType.INSTANCE, StringType.INSTANCE));
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.implicitCast(NullType.INSTANCE, TimeStampNsType.INSTANCE));
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.implicitCast(
                        TimeStampNsType.INSTANCE, AnyDataType.INSTANCE_WITHOUT_INDEX));
        Assertions.assertEquals(Optional.empty(),
                TypeCoercionUtils.implicitCast(TimeStampNsType.INSTANCE, DateTimeV2Type.MAX));
        Assertions.assertEquals(Optional.of(FloatType.INSTANCE),
                TypeCoercionUtils.implicitCast(TimeStampNsType.INSTANCE, FloatType.INSTANCE));
        Assertions.assertEquals(Optional.of(DoubleType.INSTANCE),
                TypeCoercionUtils.implicitCast(TimeStampNsType.INSTANCE, DoubleType.INSTANCE));
        Assertions.assertEquals(Optional.empty(),
                TypeCoercionUtils.implicitCast(TimeStampNsType.INSTANCE, IntegerType.INSTANCE));
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.implicitCast(DateTimeV2Type.MAX, TimeStampNsType.INSTANCE));
    }

    @Test
    public void testTimestampNsImplicitCastsDoNotUseExplicitCastFallback() {
        for (DataType source : ImmutableList.of(IntegerType.INSTANCE, DecimalV3Type.SYSTEM_DEFAULT,
                DateV2Type.INSTANCE, TimeStampTzType.of(3), TimeV2Type.of(3))) {
            Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                    TypeCoercionUtils.implicitCast(source, TimeStampNsType.INSTANCE));
        }
        // These casts exist, but implicit type-only coercion must not lose NS precision or representation.
        for (DataType target : ImmutableList.of(DateV2Type.INSTANCE, DateTimeV2Type.MAX,
                TimeStampTzType.MAX, TimeV2Type.MAX, BigIntType.INSTANCE, VariantType.INSTANCE)) {
            Assertions.assertTrue(CheckCast.check(TimeStampNsType.INSTANCE, target, false));
            Assertions.assertTrue(TypeCoercionUtils.implicitCast(TimeStampNsType.INSTANCE, target).isEmpty());
        }
        for (DataType source : ImmutableList.of(BooleanType.INSTANCE, JsonType.INSTANCE, VariantType.INSTANCE)) {
            Assertions.assertTrue(TypeCoercionUtils.implicitCast(source, TimeStampNsType.INSTANCE).isEmpty());
        }
    }

    @Test
    public void testNestedTimestampNsImplicitCastsPreservePrimitiveRestrictions() {
        DataType nsArray = ArrayType.of(TimeStampNsType.INSTANCE);
        Assertions.assertEquals(Optional.of(nsArray),
                TypeCoercionUtils.implicitCast(ArrayType.of(DateV2Type.INSTANCE), nsArray));
        Assertions.assertTrue(TypeCoercionUtils.implicitCast(
                nsArray, ArrayType.of(DateTimeV2Type.MAX)).isEmpty());
        Assertions.assertTrue(TypeCoercionUtils.implicitCast(
                ArrayType.of(BooleanType.INSTANCE), nsArray).isEmpty());

        DataType nsMap = MapType.of(StringType.INSTANCE, TimeStampNsType.INSTANCE);
        Assertions.assertEquals(Optional.of(nsMap), TypeCoercionUtils.implicitCast(
                MapType.of(StringType.INSTANCE, DateV2Type.INSTANCE), nsMap));
        Assertions.assertTrue(TypeCoercionUtils.implicitCast(
                nsMap, MapType.of(StringType.INSTANCE, TimeStampTzType.MAX)).isEmpty());
        Assertions.assertTrue(TypeCoercionUtils.implicitCast(MapType.of(TimeStampNsType.INSTANCE, StringType.INSTANCE),
                MapType.of(DateTimeV2Type.MAX, StringType.INSTANCE)).isEmpty());

        StructType nsStruct = new StructType(ImmutableList.of(
                new StructField("event_time", TimeStampNsType.INSTANCE, true, "")));
        StructType datetimeStruct = new StructType(ImmutableList.of(
                new StructField("event_time", DateTimeV2Type.MAX, true, "")));
        Assertions.assertTrue(TypeCoercionUtils.implicitCast(nsStruct, datetimeStruct).isEmpty());
    }

    @Test
    public void testTemporalCommonTypePrecedenceWithoutTimestampNs() {
        Assertions.assertEquals(Optional.of(DateTimeV2Type.MAX), TypeCoercionUtils.findWiderTypeForTwo(
                DateTimeV2Type.of(3), TimeStampTzType.MAX, false, false));
        Assertions.assertEquals(Optional.of(DateTimeV2Type.MAX), TypeCoercionUtils.findWiderTypeForTwo(
                DateTimeV2Type.of(3), TimeV2Type.MAX, false, false));
        Assertions.assertEquals(Optional.of(DateTimeV2Type.MAX), TypeCoercionUtils.findWiderTypeForTwo(
                TimeStampTzType.of(3), TimeV2Type.MAX, false, false));
        Assertions.assertEquals(Optional.of(TimeStampTzType.MAX), TypeCoercionUtils.findWiderTypeForTwo(
                TimeStampTzType.of(3), TimeStampTzType.MAX, false, false));
        Assertions.assertEquals(Optional.of(TimeV2Type.MAX), TypeCoercionUtils.findWiderTypeForTwo(
                TimeV2Type.of(3), TimeV2Type.MAX, false, false));
    }

    @Test
    public void testTimestampNsComparisonCoercionInBothModes() {
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            for (boolean newBehavior : ImmutableList.of(false, true)) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;

                EqualTo stringComparison = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                        new EqualTo(new SlotReference("ts", TimeStampNsType.INSTANCE),
                                new SlotReference("s", StringType.INSTANCE)));
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        stringComparison.left().getDataType());
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        stringComparison.right().getDataType());

                EqualTo timestampNsAndDateTime = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                        new EqualTo(new SlotReference("ts", TimeStampNsType.INSTANCE),
                                new SlotReference("dt", DateTimeV2Type.MAX)));
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        timestampNsAndDateTime.left().getDataType());
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        timestampNsAndDateTime.right().getDataType());
                EqualTo dateTimeAndTimestampNs = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                        new EqualTo(new SlotReference("dt", DateTimeV2Type.MAX),
                                new SlotReference("ts", TimeStampNsType.INSTANCE)));
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        dateTimeAndTimestampNs.left().getDataType());
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        dateTimeAndTimestampNs.right().getDataType());

                EqualTo timestampNsAndTime = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                        new EqualTo(new SlotReference("ts", TimeStampNsType.INSTANCE),
                                new SlotReference("time", TimeV2Type.MAX)));
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        timestampNsAndTime.left().getDataType());
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        timestampNsAndTime.right().getDataType());

                for (DataType widerDateLikeType : ImmutableList.of(DateType.INSTANCE, DateV2Type.INSTANCE)) {
                    EqualTo normalizedComparison = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                            new EqualTo(new SlotReference("ts", TimeStampNsType.INSTANCE),
                                    new SlotReference("wider", widerDateLikeType)));
                    Assertions.assertEquals(TimeStampNsType.INSTANCE,
                            normalizedComparison.left().getDataType());
                    Assertions.assertEquals(TimeStampNsType.INSTANCE,
                            normalizedComparison.right().getDataType());
                    Assertions.assertEquals(TimeStampNsType.INSTANCE,
                            org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation
                                    .getAssignmentCompatibleType(TimeStampNsType.INSTANCE, widerDateLikeType));
                }
                for (DataType compatibleDateTimeType : ImmutableList.of(
                        DateTimeType.INSTANCE, DateTimeV2Type.MAX, TimeStampTzType.MAX)) {
                    EqualTo normalizedComparison = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                            new EqualTo(new SlotReference("ts", TimeStampNsType.INSTANCE),
                                    new SlotReference("datetime", compatibleDateTimeType)));
                    Assertions.assertEquals(TimeStampNsType.INSTANCE,
                            normalizedComparison.left().getDataType());
                    Assertions.assertEquals(TimeStampNsType.INSTANCE,
                            normalizedComparison.right().getDataType());
                    Assertions.assertEquals(TimeStampNsType.INSTANCE,
                            org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation
                                    .getAssignmentCompatibleType(
                                            TimeStampNsType.INSTANCE, compatibleDateTimeType));
                }

                Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                        TypeCoercionUtils.findWiderCommonTypeByVariable(
                                ImmutableList.of(TimeStampTzType.MAX, TimeV2Type.MAX,
                                        TimeStampNsType.INSTANCE), false, false));
                Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                        TypeCoercionUtils.findWiderCommonTypeByVariable(
                                ImmutableList.of(DateTimeV2Type.MAX, TimeStampNsType.INSTANCE),
                                false, false));

                InPredicate mixedIn = (InPredicate) TypeCoercionUtils.processInPredicate(new InPredicate(
                        new SlotReference("ts", TimeStampNsType.INSTANCE), ImmutableList.of(
                                new SlotReference("time", TimeV2Type.MAX))));
                for (Expression child : mixedIn.children()) {
                    Assertions.assertEquals(TimeStampNsType.INSTANCE, child.getDataType());
                }
                Expression mixedTimestampTzIn = TypeCoercionUtils.processInPredicate(
                        new InPredicate(new SlotReference("ts", TimeStampNsType.INSTANCE), ImmutableList.of(
                                new SlotReference("tz", TimeStampTzType.MAX))));
                Assertions.assertInstanceOf(InPredicate.class, mixedTimestampTzIn);
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        mixedTimestampTzIn.child(1).getDataType());

                SlotReference timestampNs = new SlotReference("ts", TimeStampNsType.INSTANCE);
                SlotReference datetime = new SlotReference("dt", DateTimeV2Type.MAX);
                SlotReference timestampTz = new SlotReference("tz", TimeStampTzType.MAX);
                SlotReference time = new SlotReference("time", TimeV2Type.MAX);
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        new If(BooleanLiteral.TRUE, timestampNs, timestampTz).getSignature().returnType);
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        new NullIf(timestampNs, time).getSignature().returnType);
                Expression mixedColumnIn = TypeCoercionUtils.processInPredicate(
                        new InPredicate(timestampNs, ImmutableList.of(datetime)));
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        mixedColumnIn.child(0).getDataType());
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        mixedColumnIn.child(1).getDataType());
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        new Nvl(timestampNs, datetime).getSignature().returnType);
                Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        new Coalesce(timestampNs, datetime, timestampTz, time).getSignature().returnType);
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
        }
    }

    @Test
    public void testTimestampNsJoinComparisonUsesStrictCast() {
        for (DataType temporalType : ImmutableList.of(
                DateType.INSTANCE, DateV2Type.INSTANCE, DateTimeType.INSTANCE,
                DateTimeV2Type.MAX, TimeStampTzType.MAX)) {
            assertTimestampNsJoinComparisonUsesStrictCast(temporalType, false);
            assertTimestampNsJoinComparisonUsesStrictCast(temporalType, true);
        }

        NullSafeEqual nullSafeEqual = (NullSafeEqual) TypeCoercionUtils.processJoinComparisonPredicate(
                new NullSafeEqual(new SlotReference("ts", TimeStampNsType.INSTANCE),
                        new SlotReference("dt", DateTimeV2Type.MAX)));
        Assertions.assertEquals(TimeStampNsType.INSTANCE, nullSafeEqual.left().getDataType());
        Assertions.assertEquals(TimeStampNsType.INSTANCE, nullSafeEqual.right().getDataType());
        Assertions.assertTrue(((Cast) nullSafeEqual.right()).isStrict());

        GreaterThan nonEquality = (GreaterThan) TypeCoercionUtils.processJoinComparisonPredicate(
                new GreaterThan(new SlotReference("ts", TimeStampNsType.INSTANCE),
                        new SlotReference("dt", DateTimeV2Type.MAX)));
        Assertions.assertEquals(TimeStampNsType.INSTANCE, nonEquality.left().getDataType());
        Assertions.assertEquals(TimeStampNsType.INSTANCE,
                        nonEquality.right().getDataType());
    }

    @Test
    public void testTimestampTzLiteralPreservesTimestampNsColumnCoercion() {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().setTimeZone("Asia/Shanghai");
        connectContext.setThreadLocalInfo();
        try {
            SlotReference timestampNs = new SlotReference("ts", TimeStampNsType.INSTANCE);
            TimestampTzLiteral safe = new TimestampTzLiteral("2024-01-02 00:00:00Z");
            TimestampTzLiteral outside = new TimestampTzLiteral("9999-05-11 23:47:16Z");

            EqualTo safeComparison = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                    new EqualTo(timestampNs, safe));
            Assertions.assertEquals(TimeStampNsType.INSTANCE, safeComparison.left().getDataType());
            Assertions.assertEquals(TimeStampNsType.INSTANCE, safeComparison.right().getDataType());

            EqualTo outsideComparison = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                    new EqualTo(timestampNs, outside));
            Assertions.assertEquals(TimeStampNsType.INSTANCE, outsideComparison.left().getDataType());
            Assertions.assertEquals(TimeStampNsType.INSTANCE,
                    outsideComparison.right().getDataType());

            InPredicate safeIn = (InPredicate) TypeCoercionUtils.processInPredicate(
                    new InPredicate(timestampNs, ImmutableList.of(safe)));
            safeIn.children().forEach(child -> Assertions.assertEquals(
                    TimeStampNsType.INSTANCE, child.getDataType()));

            SlotReference timestampTz = new SlotReference("tz", TimeStampTzType.MAX);
            TimeStampNsLiteral exactTimestampNs = new TimeStampNsLiteral(
                    "2024-01-02 08:00:00.123456000");
            EqualTo timestampTzComparison = (EqualTo) TypeCoercionUtils.processComparisonPredicate(
                    new EqualTo(timestampTz, exactTimestampNs));
            Assertions.assertEquals(TimeStampNsType.INSTANCE,
                    timestampTzComparison.left().getDataType());
            Assertions.assertEquals(TimeStampNsType.INSTANCE,
                    timestampTzComparison.right().getDataType());
            Assertions.assertTrue(((Cast) timestampTzComparison.left()).isStrict());

            InPredicate timestampTzIn = (InPredicate) TypeCoercionUtils.processInPredicate(
                    new InPredicate(timestampTz, ImmutableList.of(exactTimestampNs)));
            timestampTzIn.children().forEach(child -> Assertions.assertEquals(
                    TimeStampNsType.INSTANCE, child.getDataType()));
        } finally {
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testDecimalArithmeticWithWiderOperandInDecimal128Mode() {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().enableDecimal256 = false;
        connectContext.setThreadLocalInfo();
        try {
            // a decimal256 column, or a view output analyzed with enable_decimal256 on
            SlotReference wide = new SlotReference("d256", DecimalV3Type.createDecimalV3TypeNoCheck(76, 10));
            DecimalV3Literal narrow = new DecimalV3Literal(DecimalV3Type.createDecimalV3Type(38, 10),
                    new BigDecimal("1.0000000000"));
            DecimalV3Type expected = DecimalV3Type.createDecimalV3Type(38, 10);

            List<BinaryArithmetic> arithmetics = ImmutableList.of(new Add(wide, narrow), new Subtract(wide, narrow),
                    new Mod(wide, narrow), new Add(narrow, wide), new Add(wide, new IntegerLiteral(1)));
            for (BinaryArithmetic arithmetic : arithmetics) {
                Expression coerced = TypeCoercionUtils.processBinaryArithmetic(arithmetic);
                Assertions.assertEquals(expected, coerced.getDataType(), arithmetic.toSql());
                Assertions.assertEquals(expected, coerced.child(0).getDataType(), arithmetic.toSql());
                Assertions.assertEquals(expected, coerced.child(1).getDataType(), arithmetic.toSql());
            }
            Expression add = TypeCoercionUtils.processBinaryArithmetic(new Add(wide, narrow));
            Assertions.assertInstanceOf(Cast.class, add.child(0));
            Assertions.assertEquals(wide, add.child(0).child(0));

            // an operand whose integral part fits in decimal128 keeps it, only the scale is reduced
            SlotReference wideScale = new SlotReference("multi", DecimalV3Type.createDecimalV3TypeNoCheck(41, 11));
            Expression addWideScale = TypeCoercionUtils.processBinaryArithmetic(
                    new Add(wideScale, new IntegerLiteral(1)));
            Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 8), addWideScale.getDataType());
            Assertions.assertEquals(new Cast(wideScale, DecimalV3Type.createDecimalV3Type(38, 8)),
                    addWideScale.child(0));

            // multiply does not cast its children to the return type, so the wide operand is kept
            Expression multiply = TypeCoercionUtils.processBinaryArithmetic(new Multiply(wide, narrow));
            Assertions.assertEquals(wide, multiply.child(0));
            Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 6), multiply.getDataType());

            // decimal256 mode keeps the wide result type
            connectContext.getSessionVariable().enableDecimal256 = true;
            Expression add256 = TypeCoercionUtils.processBinaryArithmetic(new Add(wide, narrow));
            Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(76, 10), add256.getDataType());
            Assertions.assertEquals(wide, add256.child(0));
        } finally {
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    private void assertTimestampNsJoinComparisonUsesStrictCast(DataType temporalType, boolean temporalOnLeft) {
        SlotReference timestampNs = new SlotReference("ts", TimeStampNsType.INSTANCE);
        SlotReference temporal = new SlotReference("temporal", temporalType);
        EqualTo comparison = temporalOnLeft
                ? new EqualTo(temporal, timestampNs) : new EqualTo(timestampNs, temporal);

        EqualTo normalized = (EqualTo) TypeCoercionUtils.processJoinComparisonPredicate(comparison);
        Assertions.assertEquals(TimeStampNsType.INSTANCE, normalized.left().getDataType());
        Assertions.assertEquals(TimeStampNsType.INSTANCE, normalized.right().getDataType());
        Expression castExpression = temporalOnLeft ? normalized.left() : normalized.right();
        Assertions.assertTrue(castExpression instanceof Cast);
        Assertions.assertTrue(((Cast) castExpression).isStrict());
        Assertions.assertFalse(((Cast) castExpression).isExplicitType());
    }

    private void assertStrictTimestampNsCast(Expression expression, Expression source) {
        Assertions.assertInstanceOf(Cast.class, expression);
        Assertions.assertEquals(source, expression.child(0));
        Assertions.assertEquals(TimeStampNsType.INSTANCE, expression.getDataType());
        Assertions.assertTrue(((Cast) expression).isStrict());
        Assertions.assertFalse(((Cast) expression).isExplicitType());
    }

    @Test
    public void testTimestampNsTemporalCoercionInBothModes() {
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            for (boolean newBehavior : ImmutableList.of(false, true)) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                for (DataType temporalType : ImmutableList.of(DateType.INSTANCE, DateV2Type.INSTANCE,
                        DateTimeType.INSTANCE, DateTimeV2Type.SYSTEM_DEFAULT, DateTimeV2Type.of(3),
                        DateTimeV2Type.MAX, TimeStampTzType.MAX)) {
                    Expression temporal = new SlotReference("temporal", temporalType);
                    for (Expression timestampNs : ImmutableList.of(
                            new SlotReference("ts", TimeStampNsType.INSTANCE),
                            new TimeStampNsLiteral("2024-01-01 00:00:00.000000001"),
                            new TimeStampNsLiteral("2024-01-01 00:00:00.000001000"))) {
                        for (ComparisonPredicate comparison : ImmutableList.of(
                                new EqualTo(temporal, timestampNs), new NullSafeEqual(temporal, timestampNs),
                                new LessThan(temporal, timestampNs), new LessThanEqual(temporal, timestampNs),
                                new GreaterThan(temporal, timestampNs), new GreaterThanEqual(temporal, timestampNs))) {
                            for (ComparisonPredicate ordered : ImmutableList.of(comparison, comparison.commute())) {
                                Expression normalized = TypeCoercionUtils.processComparisonPredicate(ordered);
                                normalized.children().forEach(child -> Assertions.assertEquals(
                                        TimeStampNsType.INSTANCE, child.getDataType()));
                                assertStrictTimestampNsCast(normalized.child(ordered.left() == temporal ? 0 : 1),
                                        temporal);
                            }
                        }
                        for (InPredicate in : ImmutableList.of(
                                new InPredicate(temporal, ImmutableList.of(timestampNs, NullLiteral.INSTANCE)),
                                new InPredicate(timestampNs, ImmutableList.of(temporal, NullLiteral.INSTANCE)))) {
                            InPredicate normalized = (InPredicate) TypeCoercionUtils.processInPredicate(in);
                            normalized.children().forEach(child -> Assertions.assertEquals(
                                    TimeStampNsType.INSTANCE, child.getDataType()));
                            assertStrictTimestampNsCast(normalized.child(in.getCompareExpr() == temporal ? 0 : 1),
                                    temporal);
                            Assertions.assertTrue(normalized.getOptions().get(1).isNullLiteral());
                        }
                        CaseWhen caseWhen = (CaseWhen) TypeCoercionUtils.processCaseWhen(new CaseWhen(
                                ImmutableList.of(new WhenClause(BooleanLiteral.TRUE, timestampNs)), temporal));
                        Assertions.assertEquals(TimeStampNsType.INSTANCE, caseWhen.getDataType());
                        assertStrictTimestampNsCast(caseWhen.getDefaultValue().get(), temporal);
                        for (BoundFunction function : ImmutableList.of(new Coalesce(timestampNs, temporal),
                                new If(BooleanLiteral.TRUE, timestampNs, temporal), new Nvl(timestampNs, temporal),
                                new NullIf(timestampNs, temporal), new NullIf(temporal, timestampNs),
                                new Greatest(timestampNs, temporal))) {
                            Expression normalized = TypeCoercionUtils.processBoundFunction(function);
                            Assertions.assertEquals(TimeStampNsType.INSTANCE, normalized.getDataType());
                            normalized.children().stream().filter(child -> child instanceof Cast)
                                    .forEach(child -> assertStrictTimestampNsCast(child, temporal));
                        }
                    }
                }
                // Out-of-range literals must reach a strict cast, including IN options. They must
                // not disappear as impossible matches or fall back to a heterogeneous comparison.
                Expression timestampNs = new SlotReference("ts", TimeStampNsType.INSTANCE);
                for (Expression outside : ImmutableList.of(new DateV2Literal("2500-01-01"),
                        new DateTimeV2Literal(DateTimeV2Type.MAX, "1677-09-21 00:12:43.145224"),
                        new DateTimeV2Literal(DateTimeV2Type.MAX, "2262-04-11 23:47:16.854776"))) {
                    Expression comparison = TypeCoercionUtils.processComparisonPredicate(
                            new LessThan(timestampNs, outside));
                    assertStrictTimestampNsCast(comparison.child(1), outside);
                    InPredicate in = (InPredicate) TypeCoercionUtils.processInPredicate(
                            new InPredicate(timestampNs, ImmutableList.of(outside, NullLiteral.INSTANCE)));
                    Assertions.assertEquals(2, in.getOptions().size());
                    assertStrictTimestampNsCast(in.getOptions().get(0), outside);
                }
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
        }
    }

    @Test
    public void testTimestampNsNestedDateComparisonUsesStrictCastInBothModes() {
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().enableStrictCast = false;
        connectContext.setThreadLocalInfo();
        try {
            for (boolean newBehavior : ImmutableList.of(false, true)) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                for (DataType dateType : ImmutableList.of(DateType.INSTANCE, DateV2Type.INSTANCE)) {
                    DataType temporalType = dateType;
                    DataType timestampNsType = TimeStampNsType.INSTANCE;
                    for (int depth = 1; depth <= 2; depth++) {
                        temporalType = ArrayType.of(temporalType);
                        timestampNsType = ArrayType.of(timestampNsType);
                        Expression dates = new SlotReference("dates", temporalType);
                        Expression stamps = new SlotReference("stamps", timestampNsType);
                        for (ComparisonPredicate comparison : ImmutableList.of(
                                new EqualTo(dates, stamps), new NullSafeEqual(dates, stamps),
                                new LessThan(dates, stamps))) {
                            for (ComparisonPredicate ordered : ImmutableList.of(comparison, comparison.commute())) {
                                Expression normalized = TypeCoercionUtils.processComparisonPredicate(ordered);
                                Assertions.assertEquals(timestampNsType, normalized.child(0).getDataType());
                                Assertions.assertEquals(timestampNsType, normalized.child(1).getDataType());
                                Expression cast = normalized.child(ordered.left() == dates ? 0 : 1);
                                Assertions.assertInstanceOf(Cast.class, cast);
                                Assertions.assertEquals(dates, cast.child(0));
                                Assertions.assertTrue(((Cast) cast).isStrict());
                                Assertions.assertFalse(((Cast) cast).isExplicitType());
                            }
                        }
                    }
                }
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testTimestampNsStrictnessMatchesCorrespondingContainerLeaves() {
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().enableStrictCast = false;
        connectContext.setThreadLocalInfo();
        StructType sourceStruct = new StructType(ImmutableList.of(
                new StructField("d", DateV2Type.INSTANCE, true, ""),
                new StructField("v", BigIntType.INSTANCE, true, "")));
        StructType targetStruct = new StructType(ImmutableList.of(
                new StructField("d", DateV2Type.INSTANCE, true, ""),
                new StructField("v", TimeStampNsType.INSTANCE, true, "")));
        StructType temporalTargetStruct = new StructType(ImmutableList.of(
                new StructField("d", TimeStampNsType.INSTANCE, true, ""),
                new StructField("v", BigIntType.INSTANCE, true, "")));
        List<DataType> sources = ImmutableList.of(sourceStruct, ArrayType.of(sourceStruct),
                MapType.of(DateV2Type.INSTANCE, BigIntType.INSTANCE),
                MapType.of(IntegerType.INSTANCE, ArrayType.of(sourceStruct)));
        List<DataType> targets = ImmutableList.of(targetStruct, ArrayType.of(targetStruct),
                MapType.of(DateV2Type.INSTANCE, TimeStampNsType.INSTANCE),
                MapType.of(IntegerType.INSTANCE, ArrayType.of(targetStruct)));
        List<DataType> temporalTargets = ImmutableList.of(temporalTargetStruct,
                ArrayType.of(temporalTargetStruct), MapType.of(TimeStampNsType.INSTANCE, BigIntType.INSTANCE),
                MapType.of(IntegerType.INSTANCE, ArrayType.of(temporalTargetStruct)));
        try {
            for (boolean newBehavior : ImmutableList.of(false, true)) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                for (int i = 0; i < sources.size(); i++) {
                    Expression source = new SlotReference("source", sources.get(i));
                    DataType targetType = targets.get(i);
                    Expression target = new SlotReference("target", targetType);
                    Expression flag = new SlotReference("flag", BooleanType.INSTANCE);
                    Expression caseWhen = TypeCoercionUtils.processCaseWhen(new CaseWhen(
                            ImmutableList.of(new WhenClause(flag, source)), target));
                    Expression coalesce = TypeCoercionUtils.processBoundFunction(new Coalesce(source, target));
                    for (Expression cast : ImmutableList.of(
                            TypeCoercionUtils.castForCommonType(source, targetType),
                            TypeCoercionUtils.castForCommonTypeWithExactTarget(source, targetType),
                            caseWhen.child(0).child(1), coalesce.child(0))) {
                        Assertions.assertInstanceOf(Cast.class, cast);
                        Assertions.assertFalse(((Cast) cast).isStrict(), cast.toSql());
                        Assertions.assertEquals(source, cast.child(0));
                    }
                    for (Expression cast : ImmutableList.of(
                            TypeCoercionUtils.castForCommonType(
                                    source, temporalTargets.get(i)),
                            TypeCoercionUtils.castForCommonTypeWithExactTarget(
                                    source, temporalTargets.get(i)))) {
                        Assertions.assertInstanceOf(Cast.class, cast);
                        Assertions.assertTrue(((Cast) cast).isStrict(), cast.toSql());
                    }
                }
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testTimestampNsLiteralAndCommonTypeCoercion() {
        String timestamp = "2024-01-02 03:04:05.123456789";
        Optional<Expression> literal = TypeCoercionUtils.characterLiteralTypeCoercion(
                timestamp, TimeStampNsType.INSTANCE);
        Assertions.assertTrue(literal.isPresent());
        Assertions.assertInstanceOf(TimeStampNsLiteral.class, literal.get());
        Assertions.assertEquals(TimeStampNsType.INSTANCE, literal.get().getDataType());
        Assertions.assertTrue(TypeCoercionUtils.characterLiteralTypeCoercion(
                "2024-02-30 03:04:05.123456789", TimeStampNsType.INSTANCE).isEmpty());

        SlotReference timestampSlot = new SlotReference("ts", TimeStampNsType.INSTANCE);
        EqualTo rightString = TypeCoercionUtils.processCharacterLiteralInBinaryOperator(
                new EqualTo(timestampSlot, new StringLiteral(timestamp)));
        Assertions.assertInstanceOf(TimeStampNsLiteral.class, rightString.right());
        EqualTo leftString = TypeCoercionUtils.processCharacterLiteralInBinaryOperator(
                new EqualTo(new StringLiteral(timestamp), timestampSlot));
        Assertions.assertInstanceOf(TimeStampNsLiteral.class, leftString.left());

        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.findWiderCommonTypeForComparison(
                        ImmutableList.of(StringType.INSTANCE, TimeStampNsType.INSTANCE)));
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.findWiderCommonTypeForComparison(
                        ImmutableList.of(TimeStampNsType.INSTANCE, StringType.INSTANCE)));
        Assertions.assertEquals(Optional.of(TimeStampNsType.INSTANCE),
                TypeCoercionUtils.findCommonPrimitiveTypeForCaseWhen(
                        TimeStampNsType.INSTANCE, IntegerType.INSTANCE));

        Assertions.assertSame(TimeStampNsType.INSTANCE,
                TypeCoercionUtils.replaceTimesWithTargetPrecision(TimeStampNsType.INSTANCE, 6));
        MapType nestedTimestamp = MapType.of(IntegerType.INSTANCE,
                ArrayType.of(TimeStampNsType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasDateTimeV2Type(nestedTimestamp));
        Assertions.assertEquals(nestedTimestamp,
                TypeCoercionUtils.replaceTimesWithTargetPrecision(nestedTimestamp, 3));

        MapType normalizedNestedTimestamp = MapType.of(DecimalV3Type.SYSTEM_DEFAULT,
                ArrayType.of(TimeStampNsType.INSTANCE));
        Assertions.assertEquals(Optional.of(normalizedNestedTimestamp),
                TypeCoercionUtils.findWiderTypeForTwo(
                        nestedTimestamp, VariantType.INSTANCE, false, false));
        Optional<Expression> dateTargetWithTime = TypeCoercionUtils.characterLiteralTypeCoercion(
                "2024-01-02 03:04:05.123456", DateV2Type.INSTANCE);
        Assertions.assertTrue(dateTargetWithTime.isPresent());
        Assertions.assertEquals(DateTimeV2Type.of(6), dateTargetWithTime.get().getDataType());
    }

    @Test
    public void testTimestampNsExactCoercionInNestedResultTypes() {
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            for (boolean newBehavior : ImmutableList.of(false, true)) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;

                Expression timestampNs = new TimeStampNsLiteral("2024-01-02 03:04:05.123456789");
                Expression dateTimeV2 = new DateTimeV2Literal(
                        DateTimeV2Type.MAX, "2024-01-02 03:04:05.123456");

                CaseWhen arrayCase = (CaseWhen) TypeCoercionUtils.processCaseWhen(new CaseWhen(
                        ImmutableList.of(new WhenClause(BooleanLiteral.TRUE, new Array(timestampNs))),
                        new Array(dateTimeV2)));
                Assertions.assertEquals(ArrayType.of(TimeStampNsType.INSTANCE), arrayCase.getDataType());

                If mapIf = new If(BooleanLiteral.TRUE,
                        new CreateMap(new IntegerLiteral(1), timestampNs),
                        new CreateMap(new IntegerLiteral(1), dateTimeV2));
                Assertions.assertEquals(MapType.of(IntegerType.INSTANCE, TimeStampNsType.INSTANCE),
                        mapIf.getSignature().returnType);

                Coalesce structCoalesce = new Coalesce(
                        new CreateStruct(new IntegerLiteral(1), timestampNs),
                        new CreateStruct(new IntegerLiteral(1), dateTimeV2));
                StructType structType = (StructType) structCoalesce.getSignature().returnType;
                Assertions.assertEquals(IntegerType.INSTANCE, structType.getFields().get(0).getDataType());
                Assertions.assertEquals(TimeStampNsType.INSTANCE, structType.getFields().get(1).getDataType());

                Expression dateTimeArrayColumn = new SlotReference(
                        "datetime_array", ArrayType.of(DateTimeV2Type.MAX));
                Assertions.assertEquals(ArrayType.of(TimeStampNsType.INSTANCE),
                        new If(BooleanLiteral.TRUE, new Array(timestampNs), dateTimeArrayColumn)
                                .getSignature().returnType);
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
        }
    }

    @Test
    public void testImplicitCastAccept() {
        IntegerType integerType = IntegerType.INSTANCE;
        IntegralType integralType = IntegralType.INSTANCE;
        Assertions.assertEquals(integerType, TypeCoercionUtils.implicitCast(integerType, integralType).get());
    }

    @Test
    public void testImplicitCastFallbackUsesCastLegalityInBothModes() {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();
        try {
            for (boolean strict : new boolean[] {false, true}) {
                connectContext.getSessionVariable().enableStrictCast = strict;
                Assertions.assertEquals(Optional.of(TimeStampTzType.of(3)), TypeCoercionUtils.implicitCast(
                        DateTimeV2Type.of(3), TimeStampTzType.of(3)));
                Assertions.assertEquals(Optional.of(DateTimeV2Type.of(3)), TypeCoercionUtils.implicitCast(
                        TimeStampTzType.of(3), DateTimeV2Type.of(3)));
                Assertions.assertEquals(Optional.of(DateTimeV2Type.of(3)), TypeCoercionUtils.implicitCast(
                        TimeV2Type.of(3), DateTimeV2Type.of(3)));
                Assertions.assertEquals(Optional.of(DateV2Type.INSTANCE),
                        TypeCoercionUtils.implicitCast(StringType.INSTANCE, DateV2Type.INSTANCE));
                Assertions.assertEquals(Optional.of(IPv6Type.INSTANCE),
                        TypeCoercionUtils.implicitCast(IPv4Type.INSTANCE, IPv6Type.INSTANCE));
                Assertions.assertEquals(Optional.of(IntegerType.INSTANCE),
                        TypeCoercionUtils.implicitCast(BooleanType.INSTANCE, IntegerType.INSTANCE));
                Assertions.assertEquals(strict ? Optional.empty() : Optional.of(DoubleType.INSTANCE),
                        TypeCoercionUtils.implicitCast(DateV2Type.INSTANCE, DoubleType.INSTANCE));

                Assertions.assertTrue(TypeCoercionUtils.implicitCast(
                        BooleanType.INSTANCE, DateV2Type.INSTANCE).isEmpty());
                Assertions.assertTrue(TypeCoercionUtils.implicitCast(
                        BitmapType.INSTANCE, IntegerType.INSTANCE).isEmpty());
                Assertions.assertTrue(TypeCoercionUtils.implicitCast(
                        IntegerType.INSTANCE, ArrayType.of(IntegerType.INSTANCE)).isEmpty());
            }
        } finally {
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testImplicitCastTemporalWildcardsKeepConcretePrecision() {
        DataType datetime = DateTimeV2Type.of(3);
        DataType time = TimeV2Type.of(4);
        DataType timestampTz = TimeStampTzType.of(5);
        Assertions.assertSame(datetime,
                TypeCoercionUtils.implicitCast(datetime, DateTimeV2Type.WILDCARD).orElseThrow());
        Assertions.assertSame(time,
                TypeCoercionUtils.implicitCast(time, TimeV2Type.WILDCARD).orElseThrow());
        Assertions.assertSame(timestampTz,
                TypeCoercionUtils.implicitCast(timestampTz, TimeStampTzType.WILDCARD).orElseThrow());
        Assertions.assertEquals(Optional.of(ArrayType.of(time)),
                TypeCoercionUtils.implicitCast(ArrayType.of(time), ArrayType.of(TimeV2Type.WILDCARD)));
        Assertions.assertEquals(Optional.of(MapType.of(datetime, timestampTz)), TypeCoercionUtils.implicitCast(
                MapType.of(datetime, timestampTz), MapType.of(DateTimeV2Type.WILDCARD, TimeStampTzType.WILDCARD)));
    }

    @Test
    public void testImplicitCastNullType() {
        NullType nullType = NullType.INSTANCE;
        IntegralType integralType = IntegralType.INSTANCE;
        Assertions.assertEquals(integralType.defaultConcreteType(),
                TypeCoercionUtils.implicitCast(nullType, integralType).get());
    }

    @Test
    public void testImplicitCastNumericWithExpectDecimal() {
        BigIntType bigIntType = BigIntType.INSTANCE;
        DecimalV2Type decimalV2Type = DecimalV2Type.createDecimalV2Type(27, 9);
        Assertions.assertEquals(DecimalV2Type.forType(bigIntType),
                TypeCoercionUtils.implicitCast(bigIntType, decimalV2Type).get());
    }

    @Test
    public void testImplicitCastNumericWithExpectNumeric() {
        BigIntType bigIntType = BigIntType.INSTANCE;
        IntegerType integerType = IntegerType.INSTANCE;
        Assertions.assertEquals(integerType, TypeCoercionUtils.implicitCast(bigIntType, integerType).get());
    }

    @Test
    public void testImplicitCastStringToDecimal() {
        StringType stringType = StringType.INSTANCE;
        DecimalV2Type decimalV2Type = DecimalV2Type.SYSTEM_DEFAULT;
        Assertions.assertEquals(decimalV2Type, TypeCoercionUtils.implicitCast(stringType, decimalV2Type).get());
    }

    @Test
    public void testImplicitCastStringToNumeric() {
        VarcharType varcharType = VarcharType.createVarcharType(10);
        IntegerType integerType = IntegerType.INSTANCE;
        Assertions.assertEquals(integerType, TypeCoercionUtils.implicitCast(varcharType, integerType).get());
    }

    @Test
    public void testImplicitCastFromPrimitiveToString() {
        BigIntType bigIntType = BigIntType.INSTANCE;
        StringType stringType = StringType.INSTANCE;
        Assertions.assertEquals(stringType, TypeCoercionUtils.implicitCast(bigIntType, stringType).get());
    }

    @Test
    public void testVariantToJsonImplicitCast() {
        Assertions.assertEquals(JsonType.INSTANCE,
                TypeCoercionUtils.implicitCast(VariantType.INSTANCE, JsonType.INSTANCE).get());
    }

    @Test
    public void testVariantToJsonFunctionSignature() {
        Assertions.assertTrue(ExplicitlyCastableSignature.isExplicitlyCastable(
                JsonType.INSTANCE, VariantType.INSTANCE));
    }

    @Test
    public void testToJsonAcceptsVariantArgument() {
        SlotReference variant = new SlotReference("v", new VariantType(100));
        FunctionSignature signature = new ToJson(variant).getSignature();
        Assertions.assertEquals(JsonType.INSTANCE, signature.returnType);
        Assertions.assertEquals(variant.getDataType(), signature.getArgType(0));
        // JSON builders keep converting a Variant argument through to_json.
        Expression array = new JsonArray(variant).rewriteWhenAnalyze();
        Assertions.assertEquals(new ToJson(variant), array.child(0));
    }

    @Test
    public void testVariantExistingImplicitCastsArePreserved() {
        Assertions.assertEquals(IntegerType.INSTANCE,
                TypeCoercionUtils.implicitCast(VariantType.INSTANCE, IntegerType.INSTANCE).get());
        Assertions.assertEquals(StringType.INSTANCE,
                TypeCoercionUtils.implicitCast(VariantType.INSTANCE, StringType.INSTANCE).get());
        Assertions.assertEquals(JsonType.INSTANCE,
                TypeCoercionUtils.implicitCast(JsonType.INSTANCE, JsonType.INSTANCE).get());
        Assertions.assertEquals(JsonType.INSTANCE,
                TypeCoercionUtils.implicitCast(StringType.INSTANCE, JsonType.INSTANCE).get());
    }

    @Test
    public void testVariantCommonTypeIgnoresStorageProperties() {
        VariantType v1 = new VariantType(100);
        VariantType anotherV1 = new VariantType(200);

        Assertions.assertEquals(VariantType.INSTANCE,
                TypeCoercionUtils.findWiderTypeForTwo(v1, anotherV1, false, true).get());
        Assertions.assertEquals(VariantType.INSTANCE,
                TypeCoercionUtils.findWiderTypeForTwo(anotherV1, v1, false, true).get());
        Assertions.assertEquals(ArrayType.of(VariantType.INSTANCE), TypeCoercionUtils.findWiderTypeForTwo(
                ArrayType.of(v1), ArrayType.of(anotherV1), false, true).get());

        Assertions.assertEquals(VariantType.INSTANCE,
                TypeCoercionUtils.findCommonPrimitiveTypeForCaseWhen(v1, anotherV1).get());
        Assertions.assertEquals(ArrayType.of(VariantType.INSTANCE),
                TypeCoercionUtils.findWiderCommonTypeForCaseWhen(
                        ImmutableList.of(ArrayType.of(v1), ArrayType.of(anotherV1))).get());

        Assertions.assertEquals(v1,
                TypeCoercionUtils.findWiderTypeForTwo(v1, new VariantType(100), false, true).get());
    }

    @Test
    public void testCoalesceCastsRequiredStructFieldsToNullableLayout() {
        StructType nullableStruct = new StructType(ImmutableList.of(
                new StructField("name", VarcharType.createVarcharType(10), true, ""),
                new StructField("age", IntegerType.INSTANCE, true, "")));
        SlotReference nullableStructSlot = new SlotReference("value", nullableStruct, true);
        StructLiteral requiredStruct = new StructLiteral(ImmutableList.of(
                new StringLiteral("Charlie"), new IntegerLiteral(18)));

        Expression coerced = TypeCoercionUtils.processBoundFunction(
                new Coalesce(nullableStructSlot, requiredStruct));

        Assertions.assertInstanceOf(Cast.class, coerced.child(1));
        StructType castType = (StructType) coerced.child(1).getDataType();
        Assertions.assertTrue(castType.getFields().get(0).isNullable());
        Assertions.assertTrue(castType.getFields().get(1).isNullable());
    }

    @Test
    public void testLegacyCaseWhenUnionsStructFieldNullabilityInBothOrders() {
        StructType required = new StructType(ImmutableList.of(
                new StructField("event_time", DateTimeV2Type.of(3), false, "")));
        StructType nullable = new StructType(ImmutableList.of(
                new StructField("event_time", DateTimeV2Type.of(6), true, "")));

        StructType leftRequired = (StructType) TypeCoercionUtils.findWiderCommonTypeForCaseWhen(
                ImmutableList.of(required, nullable)).orElseThrow();
        StructType leftNullable = (StructType) TypeCoercionUtils.findWiderCommonTypeForCaseWhen(
                ImmutableList.of(nullable, required)).orElseThrow();

        Assertions.assertTrue(leftRequired.getFields().get(0).isNullable());
        Assertions.assertTrue(leftNullable.getFields().get(0).isNullable());
    }

    @Test
    public void testLegacySetOperationIncludesCastNullability() {
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        GlobalVariable.enableNewTypeCoercionBehavior = false;
        try {
            StructType millis = new StructType(ImmutableList.of(
                    new StructField("event_time", DateTimeV2Type.of(3), false, "")));
            StructType micros = new StructType(ImmutableList.of(
                    new StructField("event_time", DateTimeV2Type.of(6), false, "")));

            StructType common = (StructType) org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation
                    .getAssignmentCompatibleType(millis, micros);

            Assertions.assertTrue(common.getFields().get(0).isNullable());
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
        }
    }

    @Test
    public void testStrictStructCommonTypesKeepRequiredFields() {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().enableStrictCast = true;
        connectContext.setThreadLocalInfo();
        boolean oldBehavior = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            StructType millis = new StructType(ImmutableList.of(
                    new StructField("event_time", DateTimeV2Type.of(3), false, "")));
            StructType micros = new StructType(ImmutableList.of(
                    new StructField("event_time", DateTimeV2Type.of(6), false, "")));

            StructType wider = (StructType) TypeCoercionUtils.findWiderCommonType(
                    ImmutableList.of(millis, micros), false, false).orElseThrow();
            StructType caseWhen = (StructType) TypeCoercionUtils.findWiderCommonTypeForCaseWhen(
                    ImmutableList.of(millis, micros)).orElseThrow();
            StructType implicit = (StructType) TypeCoercionUtils.implicitCast(millis, micros).orElseThrow();
            Assertions.assertFalse(wider.getFields().get(0).isNullable());
            Assertions.assertFalse(caseWhen.getFields().get(0).isNullable());
            Assertions.assertFalse(implicit.getFields().get(0).isNullable());
            Assertions.assertTrue(CheckCast.check(wider, millis, true),
                    "a strict CASE/common result must remain consumable by a required target");
            Assertions.assertTrue(CheckCast.check(caseWhen, millis, true),
                    "a strict CASE result must remain consumable by a required target");

            for (boolean newBehavior : new boolean[] {false, true}) {
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                StructType setOperation = (StructType) org.apache.doris.nereids.trees.plans.logical
                        .LogicalSetOperation.getAssignmentCompatibleType(millis, micros);
                Assertions.assertFalse(setOperation.getFields().get(0).isNullable(),
                        "strict set-operation casts abort instead of producing a nullable child");
                Assertions.assertTrue(CheckCast.check(setOperation, millis, true),
                        "a strict UNION result must remain consumable by a required target");
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = oldBehavior;
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testInPredicateStructIsRejected() {
        StructLiteral stringStruct = new StructLiteral(ImmutableList.of(
                new IntegerLiteral(1), new StringLiteral("2")));
        StructLiteral integerStruct = new StructLiteral(ImmutableList.of(
                new IntegerLiteral(1), new IntegerLiteral(3)));
        InPredicate predicate = new InPredicate(stringStruct,
                ImmutableList.of(integerStruct, NullLiteral.INSTANCE));

        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> TypeCoercionUtils.processInPredicate(predicate));
        Assertions.assertTrue(error.getMessage().contains("in predicate could not contains complex type"),
                error.getMessage());
    }

    @Test
    public void testHasCharacterType() {
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(NullType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(BooleanType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(TinyIntType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(SmallIntType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(IntegerType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(BigIntType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(LargeIntType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(FloatType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(DoubleType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(DecimalV2Type.SYSTEM_DEFAULT));
        Assertions.assertTrue(TypeCoercionUtils.hasCharacterType(CharType.createCharType(10)));
        Assertions.assertTrue(TypeCoercionUtils.hasCharacterType(VarcharType.createVarcharType(10)));
        Assertions.assertTrue(TypeCoercionUtils.hasCharacterType(StringType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(DateTimeType.INSTANCE));
        Assertions.assertFalse(TypeCoercionUtils.hasCharacterType(DateType.INSTANCE));
    }

    @Test
    public void testCastIfNotSameType() {
        Assertions.assertEquals(new DoubleLiteral(5L),
                TypeCoercionUtils.castIfNotSameType(new DoubleLiteral(5L), DoubleType.INSTANCE));
        Assertions.assertEquals(new Cast(new DoubleLiteral(5L), BooleanType.INSTANCE),
                TypeCoercionUtils.castIfNotSameType(new DoubleLiteral(5L), BooleanType.INSTANCE));
        Assertions.assertEquals(new StringLiteral("varchar"),
                TypeCoercionUtils.castIfNotSameType(new VarcharLiteral("varchar"), StringType.INSTANCE));
        Assertions.assertEquals(new StringLiteral("char"),
                TypeCoercionUtils.castIfNotSameType(new CharLiteral("char", 4), StringType.INSTANCE));
        Assertions.assertEquals(new CharLiteral("char", 4),
                TypeCoercionUtils.castIfNotSameType(new CharLiteral("char", 4), VarcharType.createVarcharType(100)));
        Assertions.assertEquals(new StringLiteral("string"),
                TypeCoercionUtils.castIfNotSameType(new StringLiteral("string"), VarcharType.createVarcharType(100)));
    }

    @Test
    public void testStringArithmeticDefersValueConversionToCast() {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();
        try {
            // Analysis must keep a CAST in both modes. CAST evaluation returns NULL or an error.
            // The same rule applies to STRING, VARCHAR, and CHAR literals on either side.
            for (boolean strict : new boolean[] {false, true}) {
                connectContext.getSessionVariable().enableStrictCast = strict;
                for (Expression string : ImmutableList.of(new StringLiteral("abc"),
                        new VarcharLiteral("abc"), new CharLiteral("abc", 3))) {
                    IntegerLiteral one = new IntegerLiteral(1);
                    Expression left = TypeCoercionUtils.processBinaryArithmetic(new Add(string, one));
                    Expression right = TypeCoercionUtils.processBinaryArithmetic(new Add(one, string));
                    Assertions.assertEquals(new Cast(string, DoubleType.INSTANCE), left.child(0));
                    Assertions.assertEquals(new Cast(string, DoubleType.INSTANCE), right.child(1));
                    Assertions.assertEquals(DoubleType.INSTANCE, left.getDataType());
                    Assertions.assertEquals(DoubleType.INSTANCE, right.getDataType());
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
    public void testStringArithmeticKeepsNumericTypeSelection() {
        // An integer string must still use integer arithmetic. It must not become DOUBLE.
        Expression integer = TypeCoercionUtils.processBinaryArithmetic(
                new Add(new StringLiteral("1"), new IntegerLiteral(1)));
        Assertions.assertEquals(BigIntType.INSTANCE, integer.getDataType());

        // DOUBLE accepts spaces around a number. BigDecimal rejects this input before CAST runs.
        StringLiteral spaced = new StringLiteral(" 1 ");
        Expression floating = TypeCoercionUtils.processBinaryArithmetic(new Add(spaced, new IntegerLiteral(1)));
        Assertions.assertEquals(new Cast(spaced, DoubleType.INSTANCE), floating.child(0));
        Assertions.assertEquals(DoubleType.INSTANCE, floating.getDataType());
    }

    @Test
    public void testDecimalArithmetic() {
        Multiply multiply = new Multiply(new DecimalLiteral(new BigDecimal("987654.321")),
                new DecimalV3Literal(new BigDecimal("123.45")));
        Expression expression = TypeCoercionUtils.processBinaryArithmetic(multiply);
        Assertions.assertEquals(expression.child(0),
                new Cast(multiply.child(0), DecimalV3Type.createDecimalV3Type(9, 3)));

        Divide divide = new Divide(new DecimalLiteral(new BigDecimal("987654.321")),
                new DecimalV3Literal(new BigDecimal("123.45")));
        expression = TypeCoercionUtils.processBinaryArithmetic(divide);
        Assertions.assertEquals(expression.child(0),
                new Cast(multiply.child(0), DecimalV3Type.createDecimalV3Type(9, 3)));

        Add add = new Add(new DecimalLiteral(new BigDecimal("987654.321")),
                new DecimalV3Literal(new BigDecimal("123.45")));
        expression = TypeCoercionUtils.processBinaryArithmetic(add);
        Assertions.assertEquals(expression.child(0),
                new Cast(multiply.child(0), DecimalV3Type.createDecimalV3Type(10, 3)));

        Subtract sub = new Subtract(new DecimalLiteral(new BigDecimal("987654.321")),
                new DecimalV3Literal(new BigDecimal("123.45")));
        expression = TypeCoercionUtils.processBinaryArithmetic(sub);
        Assertions.assertEquals(expression.child(0),
                new Cast(multiply.child(0), DecimalV3Type.createDecimalV3Type(10, 3)));
    }

    @Test
    public void testProcessInDowngrade() {
        // DecimalV2 slot vs DecimalV3 literal
        InPredicate decimalDowngrade = new InPredicate(
                new SlotReference("c1", DecimalV2Type.createDecimalV2Type(15, 6)),
                ImmutableList.of(
                        new DecimalV3Literal(BigDecimal.valueOf(12345.1234567)),
                        new DecimalLiteral(BigDecimal.valueOf(12345.1234))));
        decimalDowngrade = (InPredicate) TypeCoercionUtils.processInPredicate(decimalDowngrade);
        Assertions.assertEquals(DecimalV2Type.createDecimalV2Type(16, 7), decimalDowngrade.getCompareExpr().getDataType());

        // DateV1 slot vs DateV2 literal
        InPredicate dateDowngrade = new InPredicate(
                new SlotReference("c1", DateType.INSTANCE),
                ImmutableList.of(
                        new DateLiteral(2024, 4, 12),
                        new DateV2Literal(2024, 4, 12)));
        dateDowngrade = (InPredicate) TypeCoercionUtils.processInPredicate(dateDowngrade);
        Assertions.assertEquals(DateType.INSTANCE, dateDowngrade.getCompareExpr().getDataType());

        // DatetimeV1 slot vs DateLike literal
        InPredicate datetimeDowngrade = new InPredicate(
                new SlotReference("c1", DateTimeType.INSTANCE),
                ImmutableList.of(
                        new DateLiteral(2024, 4, 12),
                        new DateV2Literal(2024, 4, 12),
                        new DateTimeLiteral(2024, 4, 12, 18, 25, 30),
                        new DateTimeV2Literal(2024, 4, 12, 18, 25, 30, 0)));
        datetimeDowngrade = (InPredicate) TypeCoercionUtils.processInPredicate(datetimeDowngrade);
        Assertions.assertEquals(DateTimeType.INSTANCE, datetimeDowngrade.getCompareExpr().getDataType());
    }

    @Test
    public void testDecimalMaxScaleComparedWithIntegerZero() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 38);
        SlotReference column = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("v", type.toCatalogDataType()), ImmutableList.of());
        IntegerLiteral zero = new IntegerLiteral(0);
        for (boolean newBehavior : ImmutableList.of(false, true)) {
            boolean previous = GlobalVariable.enableNewTypeCoercionBehavior;
            GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
            try {
                for (ComparisonPredicate predicate : ImmutableList.of(
                        new EqualTo(column, zero), new LessThan(column, zero),
                        new EqualTo(zero, column), new GreaterThan(zero, column))) {
                    ComparisonPredicate result = (ComparisonPredicate)
                            TypeCoercionUtils.processComparisonPredicate(predicate);
                    Assertions.assertEquals(type, result.left().getDataType());
                    Assertions.assertEquals(type, result.right().getDataType());
                    Assertions.assertEquals(column, predicate.left() instanceof SlotReference
                            ? result.left() : result.right());
                }
            } finally {
                GlobalVariable.enableNewTypeCoercionBehavior = previous;
            }
        }
    }

    @Test
    public void testDecimalColumnIntegerComparisonKeepsOnlyRepresentableLiterals() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 37);
        SlotReference column = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("v", type.toCatalogDataType()), ImmutableList.of());
        for (boolean newBehavior : ImmutableList.of(false, true)) {
            boolean previous = GlobalVariable.enableNewTypeCoercionBehavior;
            GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
            try {
                for (int value : ImmutableList.of(-9, 0, 9)) {
                    for (ComparisonPredicate predicate : ImmutableList.of(
                            new EqualTo(column, new IntegerLiteral(value)),
                            new EqualTo(new IntegerLiteral(value), column))) {
                        ComparisonPredicate result = (ComparisonPredicate)
                                TypeCoercionUtils.processComparisonPredicate(predicate);
                        Assertions.assertEquals(type, result.left().getDataType());
                        Assertions.assertEquals(type, result.right().getDataType());
                        Cast implicitInteger = (Cast) (predicate.left() instanceof SlotReference
                                ? result.right() : result.left());
                        Assertions.assertTrue(implicitInteger.isComparisonCoercion());
                        Assertions.assertEquals(new IntegerLiteral(value), implicitInteger.child());
                    }
                }
                for (int value : ImmutableList.of(-10, 10)) {
                    ComparisonPredicate result = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                            new EqualTo(column, new IntegerLiteral(value)));
                    Assertions.assertNotEquals(type, result.right().getDataType());
                    if (newBehavior && result.left() instanceof Cast
                            && result.left().getDataType() instanceof DecimalV3Type) {
                        Assertions.assertTrue(((Cast) result.left()).isComparisonCoercion());
                        Assertions.assertTrue(((Cast) result.left()).withChildren(ImmutableList.of(column))
                                .isComparisonCoercion());
                    }
                }
            } finally {
                GlobalVariable.enableNewTypeCoercionBehavior = previous;
            }
        }
    }

    @Test
    public void testDecimalIntegerComparisonRetainsGroupingExpressionIdentity() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(3, 2);
        SlotReference column = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("v", type.toCatalogDataType()), ImmutableList.of());
        ComparisonPredicate integer = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                new LessThan(column, new IntegerLiteral(1)));
        ComparisonPredicate decimal = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                new LessThan(column, new DecimalV3Literal(new BigDecimal("1.00"))));
        // GROUPING SETS must distinguish the integer coercion from an explicit decimal literal.
        Assertions.assertNotEquals(integer, decimal);
        Assertions.assertFalse(integer.right() instanceof Cast
                && ((Cast) integer.right()).isComparisonCoercion());
    }

    @Test
    public void testExplicitFloatingComparisonKeepsCastIdentity() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(9, 2);
        SlotReference column = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("v", type.toCatalogDataType()), ImmutableList.of());
        DoubleLiteral floating = new DoubleLiteral(1.0);
        ComparisonPredicate comparison = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                new LessThan(column, floating));
        Assertions.assertEquals(new Cast(column, DoubleType.INSTANCE), comparison.left());
        Assertions.assertFalse(((Cast) comparison.left()).isComparisonCoercion());
    }

    @Test
    public void testInteriorDecimalLiteralKeepsGroupingCastIdentity() {
        DecimalV3Type source = DecimalV3Type.createDecimalV3Type(38, 37);
        DecimalV3Type target = DecimalV3Type.createDecimalV3Type(38, 35);
        SlotReference column = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("v", source.toCatalogDataType()), ImmutableList.of());
        Expression zero = new Cast(new IntegerLiteral(0), target);
        ComparisonPredicate comparison = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                new LessThan(column, zero));
        Assertions.assertEquals(new Cast(column, target), comparison.left());
        Assertions.assertFalse(((Cast) comparison.left()).isComparisonCoercion());
        InPredicate in = (InPredicate) TypeCoercionUtils.processInPredicate(
                new InPredicate(column, ImmutableList.of(zero, new NullLiteral(target))));
        Assertions.assertEquals(new Cast(column, target), in.getCompareExpr());
        Assertions.assertFalse(((Cast) in.getCompareExpr()).isComparisonCoercion());
        InPredicate typedNull = (InPredicate) TypeCoercionUtils.processInPredicate(
                new InPredicate(column, ImmutableList.of(zero, new Cast(new NullLiteral(), target))));
        Assertions.assertFalse(((Cast) typedNull.getCompareExpr()).isComparisonCoercion());
    }

    @Test
    public void testUnresolvedIntegerBoundPreservesRangeAndDistinctIdentity() {
        DecimalV3Type source = DecimalV3Type.createDecimalV3Type(38, 37);
        SlotReference column = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("v", source.toCatalogDataType()), ImmutableList.of());
        SlotReference integer = new SlotReference("i", TinyIntType.INSTANCE);
        ComparisonPredicate comparison = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                new LessThan(column, integer));
        Cast coerced = (Cast) comparison.left();
        Assertions.assertFalse(coerced.isComparisonCoercion());
        Assertions.assertTrue(coerced.preservesComparisonRange());
        Assertions.assertNotEquals(new Cast(column, coerced.getDataType()), coerced);
        Assertions.assertEquals(new Cast(column, coerced.getDataType()), coerced.withoutDeferredComparisonRange());
        Assertions.assertTrue(coerced.withChildren(ImmutableList.of(column)).preservesComparisonRange());
        Assertions.assertTrue(coerced.withTargetType(DecimalV3Type.createDecimalV3Type(38, 34))
                .preservesComparisonRange());

        InPredicate in = (InPredicate) TypeCoercionUtils.processInPredicate(
                new InPredicate(column, ImmutableList.of(integer)));
        Assertions.assertTrue(((Cast) in.getCompareExpr()).preservesComparisonRange());
        Assertions.assertFalse(((Cast) in.getCompareExpr()).isComparisonCoercion());
    }

    @Test
    public void testRepresentableIntegerComparisonCastIsNonNullable() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 38);
        SlotReference column = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("v", type.toCatalogDataType()), ImmutableList.of()).withNullable(false);
        ComparisonPredicate comparison = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                new EqualTo(column, new IntegerLiteral(0)));
        Cast zero = (Cast) comparison.right();
        Assertions.assertTrue(zero.isComparisonCoercion());
        Assertions.assertFalse(zero.nullable());
        Assertions.assertFalse(comparison.nullable());
        Assertions.assertFalse(zero.withChildren(ImmutableList.of(new IntegerLiteral(0))).nullable());

        DecimalV3Type smallType = DecimalV3Type.createDecimalV3Type(3, 2);
        SlotReference smallColumn = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("small_v", smallType.toCatalogDataType()), ImmutableList.of())
                .withNullable(false);
        ComparisonPredicate smallComparison = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                new EqualTo(smallColumn, new TinyIntLiteral((byte) 1)));
        Assertions.assertFalse(smallComparison.nullable());
        Assertions.assertFalse(smallComparison.right() instanceof Cast
                && ((Cast) smallComparison.right()).isComparisonCoercion());
    }

    @Test
    public void testDisabledDecimal256ColumnDoesNotConstructWideLiteral() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3TypeNotCheck256(76, 10);
        SlotReference column = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                new OlapTable(), new Column("v", type.toCatalogDataType()), ImmutableList.of());
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().enableDecimal256 = false;
        connectContext.setThreadLocalInfo();
        try {
            for (boolean newBehavior : ImmutableList.of(false, true)) {
                boolean previous = GlobalVariable.enableNewTypeCoercionBehavior;
                GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
                try {
                    for (ComparisonPredicate predicate : ImmutableList.of(
                            new LessThan(column, new IntegerLiteral(0)),
                            new LessThan(new IntegerLiteral(0), column))) {
                        ComparisonPredicate result = (ComparisonPredicate) Assertions.assertDoesNotThrow(
                                () -> TypeCoercionUtils.processComparisonPredicate(predicate));
                        // Disabled DECIMAL256 keeps the existing lossy fallback for values wider than DECIMAL128.
                        DataType fallback = newBehavior ? DecimalV3Type.createDecimalV3Type(38, 6)
                                : DoubleType.INSTANCE;
                        Assertions.assertEquals(fallback, result.left().getDataType());
                        Assertions.assertEquals(fallback, result.right().getDataType());
                    }
                } finally {
                    GlobalVariable.enableNewTypeCoercionBehavior = previous;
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
    public void testDerivedDecimalAliasKeepsNormalIntegerCoercion() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 37);
        SlotReference derivedAlias = new SlotReference("q", type);
        Assertions.assertFalse(derivedAlias.isColumnFromTable());
        for (boolean newBehavior : ImmutableList.of(false, true)) {
            boolean previous = GlobalVariable.enableNewTypeCoercionBehavior;
            GlobalVariable.enableNewTypeCoercionBehavior = newBehavior;
            try {
                for (ComparisonPredicate predicate : ImmutableList.of(
                        new EqualTo(derivedAlias, new IntegerLiteral(-9)),
                        new EqualTo(new IntegerLiteral(-9), derivedAlias))) {
                    ComparisonPredicate result = (ComparisonPredicate)
                            TypeCoercionUtils.processComparisonPredicate(predicate);
                    Assertions.assertNotEquals(type, result.left().getDataType());
                    Assertions.assertNotEquals(type, result.right().getDataType());
                }
            } finally {
                GlobalVariable.enableNewTypeCoercionBehavior = previous;
            }
        }
    }

    @Test
    public void testProcessComparisonPredicateDowngrade() {
        // DecimalV2 slot vs DecimalV3 literal
        EqualTo decimalDowngrade = new EqualTo(
                new SlotReference("c1", DecimalV2Type.createDecimalV2Type(15, 6)),
                new DecimalV3Literal(BigDecimal.valueOf(12345.1234567))
        );
        decimalDowngrade = (EqualTo) TypeCoercionUtils.processComparisonPredicate(decimalDowngrade);
        Assertions.assertEquals(DecimalV2Type.createDecimalV2Type(16, 7), decimalDowngrade.left().getDataType());

        // DateV1 slot vs DateV2 literal (this case cover right slot vs left literal)
        EqualTo dateDowngrade = new EqualTo(
                new DateV2Literal(2024, 4, 12),
                new SlotReference("c1", DateType.INSTANCE)
        );
        dateDowngrade = (EqualTo) TypeCoercionUtils.processComparisonPredicate(dateDowngrade);
        Assertions.assertEquals(DateType.INSTANCE, dateDowngrade.left().getDataType());

        // DatetimeV1 slot vs DateLike literal
        EqualTo datetimeDowngrade = new EqualTo(
                new SlotReference("c1", DateTimeType.INSTANCE),
                new DateTimeV2Literal(2024, 4, 12, 18, 25, 30, 0)
        );
        datetimeDowngrade = (EqualTo) TypeCoercionUtils.processComparisonPredicate(datetimeDowngrade);
        Assertions.assertEquals(DateTimeType.INSTANCE, datetimeDowngrade.left().getDataType());
    }

    @Test
    public void testVariantComparisonCoercion() {
        SlotReference variant = new SlotReference("v", VariantType.INSTANCE);
        SlotReference anotherVariant = new SlotReference("v2", VariantType.INSTANCE);
        SlotReference integer = new SlotReference("i", IntegerType.INSTANCE);
        ElementAt variantSubpath = new ElementAt(variant, new StringLiteral("c"));
        ElementAt anotherVariantSubpath = new ElementAt(anotherVariant, new StringLiteral("c"));

        // Variant equality uses canonical comparison, so it is accepted without a cast.
        EqualTo equality = new EqualTo(variant, anotherVariant);
        Assertions.assertSame(equality, TypeCoercionUtils.processComparisonPredicate(equality));

        NullSafeEqual nullSafeEquality = new NullSafeEqual(variant, anotherVariant);
        Assertions.assertSame(nullSafeEquality, TypeCoercionUtils.processComparisonPredicate(nullSafeEquality));

        // A bare NULL takes the Variant type on either side; an ordering comparison stays rejected.
        for (ComparisonPredicate bareNull : ImmutableList.of(
                new EqualTo(variant, NullLiteral.INSTANCE), new EqualTo(NullLiteral.INSTANCE, variant),
                new NullSafeEqual(variant, NullLiteral.INSTANCE),
                new NullSafeEqual(NullLiteral.INSTANCE, variant))) {
            Expression coerced = TypeCoercionUtils.processComparisonPredicate(bareNull);
            Assertions.assertEquals(bareNull.getClass(), coerced.getClass());
            Assertions.assertEquals(VariantType.INSTANCE, coerced.child(0).getDataType());
            Assertions.assertEquals(VariantType.INSTANCE, coerced.child(1).getDataType());
        }
        Assertions.assertThrows(AnalysisException.class,
                () -> TypeCoercionUtils.processComparisonPredicate(
                        new GreaterThan(variant, NullLiteral.INSTANCE)));

        AnalysisException ordering = Assertions.assertThrows(AnalysisException.class,
                () -> TypeCoercionUtils.processComparisonPredicate(new GreaterThan(variant, anotherVariant)));
        Assertions.assertTrue(ordering.getMessage().contains("CAST to a concrete type first"));

        for (Expression operand : ImmutableList.of(variant, variantSubpath, new Alias(variantSubpath, "x").toSlot())) {
            for (ComparisonPredicate comparison : ImmutableList.of(
                    new EqualTo(operand, integer), new GreaterThan(operand, integer))) {
                Expression coerced = TypeCoercionUtils.processComparisonPredicate(comparison);
                Assertions.assertEquals(comparison.getClass(), coerced.getClass());
                Assertions.assertTrue(coerced.child(0) instanceof Cast);
                Assertions.assertFalse(coerced.child(0).getDataType().isVariantType());
                Assertions.assertEquals(coerced.child(0).getDataType(), coerced.child(1).getDataType());
            }
        }

        EqualTo subpathEquality = new EqualTo(variantSubpath, anotherVariantSubpath);
        Assertions.assertSame(subpathEquality, TypeCoercionUtils.processComparisonPredicate(subpathEquality));

        Assertions.assertDoesNotThrow(() -> TypeCoercionUtils.processComparisonPredicate(
                new GreaterThan(new Cast(variant, IntegerType.INSTANCE), integer)));
    }

    @Test
    public void testProcessInStringCoercion() {
        // BigInt slot vs String literal
        InPredicate bigintString = new InPredicate(
                new SlotReference("c1", BigIntType.INSTANCE),
                ImmutableList.of(
                        new VarcharLiteral("200"),
                        new VarcharLiteral("922337203685477001")));
        bigintString = (InPredicate) TypeCoercionUtils.processInPredicate(bigintString);
        Assertions.assertEquals(BigIntType.INSTANCE, bigintString.getCompareExpr().getDataType());
        Assertions.assertEquals(BigIntType.INSTANCE, bigintString.getOptions().get(0).getDataType());

        // SmallInt slot vs String literal
        InPredicate smallIntString = new InPredicate(
                new SlotReference("c1", SmallIntType.INSTANCE),
                ImmutableList.of(
                        new DecimalLiteral(new BigDecimal("987654.321")),
                        new VarcharLiteral("922337203685477001")));
        smallIntString = (InPredicate) TypeCoercionUtils.processInPredicate(smallIntString);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(23, 3), smallIntString.getCompareExpr().getDataType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(23, 3), smallIntString.getOptions().get(0).getDataType());
    }

    @Test
    public void testDateStringSubMicrosecondComparisonCoercion() {
        Expression date = new SlotReference("date", DateV2Type.INSTANCE, true);
        Expression nanoString = new StringLiteral("2024-01-01 00:00:00.000000001");

        Expression dateFirst = TypeCoercionUtils.processComparisonPredicate(new EqualTo(date, nanoString));
        Assertions.assertEquals(dateFirst.child(0).getDataType(), dateFirst.child(1).getDataType());
        Assertions.assertFalse(dateFirst.child(0).getDataType().isTimeStampNsType());

        Expression stringFirst = TypeCoercionUtils.processComparisonPredicate(new EqualTo(nanoString, date));
        Assertions.assertEquals(stringFirst.child(0).getDataType(), stringFirst.child(1).getDataType());
        Assertions.assertFalse(stringFirst.child(0).getDataType().isTimeStampNsType());
    }

    @Test
    public void testDateStringSubMicrosecondInCoercion() {
        Expression date = new SlotReference("date", DateV2Type.INSTANCE, true);
        Expression nanoString = new StringLiteral("2024-01-01 00:00:00.000000001");
        Expression dateString = new StringLiteral("2024-01-02");

        InPredicate inPredicate = (InPredicate) TypeCoercionUtils.processInPredicate(
                new InPredicate(date, ImmutableList.of(nanoString, dateString)));
        Assertions.assertFalse(inPredicate.getCompareExpr().getDataType().isTimeStampNsType());
        Assertions.assertEquals(inPredicate.getCompareExpr().getDataType(),
                inPredicate.getOptions().get(0).getDataType());
        Assertions.assertDoesNotThrow(() -> ExpressionAnalyzer.FUNCTION_ANALYZER_RULE.rewrite(
                new Not(new InPredicate(date, ImmutableList.of(dateString, nanoString))), null));
    }

    @Test
    public void testCharacterLiteralTypeCoercion() {
        // Character parsing may choose a wider type instead of narrowing the literal's value.
        Assertions.assertEquals(new SmallIntLiteral((short) 128),
                TypeCoercionUtils.characterLiteralTypeCoercion("128", TinyIntType.INSTANCE).orElseThrow());
        Assertions.assertTrue(TypeCoercionUtils.characterLiteralTypeCoercion(
                "invalid", TinyIntType.INSTANCE).isEmpty());
        String date = "2020-02-02";
        // datev2
        Assertions.assertEquals(DateV2Type.INSTANCE,
                TypeCoercionUtils.characterLiteralTypeCoercion(date, DateV2Type.INSTANCE).get().getDataType());
        // datetimev2
        Assertions.assertEquals(DateTimeV2Type.of(0),
                TypeCoercionUtils.characterLiteralTypeCoercion(date, DateTimeV2Type.of(0)).get().getDataType());
        // date
        Assertions.assertEquals(DateV2Type.INSTANCE,
                TypeCoercionUtils.characterLiteralTypeCoercion(date, DateType.INSTANCE).get().getDataType());
        // datetime
        Assertions.assertEquals(DateTimeV2Type.SYSTEM_DEFAULT,
                TypeCoercionUtils.characterLiteralTypeCoercion(date, DateTimeType.INSTANCE).get().getDataType());
        // timestamptz wildcard
        Assertions.assertEquals(TimeStampTzType.SYSTEM_DEFAULT,
                TypeCoercionUtils.characterLiteralTypeCoercion("2023-08-17T01:41:18Z", TimeStampTzType.WILDCARD)
                        .get().getDataType());
        // No-zone TIMESTAMPTZ coercion uses the session timezone to define the local civil time.
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().setTimeZone("Asia/Shanghai");
        connectContext.setThreadLocalInfo();
        try {
            // timestamptz without explicit timezone keeps the literal scale during signature search
            Assertions.assertEquals(TimeStampTzType.SYSTEM_DEFAULT,
                    TypeCoercionUtils.characterLiteralTypeCoercion("2004-12-31", TimeStampTzType.MAX)
                            .get().getDataType());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testProcessBoundFunction() {
        SlotReference jsonCol = new SlotReference("c_json", JsonType.INSTANCE);
        BoundFunction sum = new Sum(jsonCol);
        Assertions.assertDoesNotThrow(() -> TypeCoercionUtils.processBoundFunction(sum));

        Expression coerced = TypeCoercionUtils.processBoundFunction(sum);
        Expression coercedArg = ((BoundFunction) coerced).child(0);
        Assertions.assertTrue(
                coercedArg.getDataType().equals(DoubleType.INSTANCE) || coercedArg.getDataType().isNumericType(),
                "The argument of SUM should be of a numeric type after type coercion."
        );

        BoundFunction avg = new Avg(jsonCol);
        Assertions.assertDoesNotThrow(() -> TypeCoercionUtils.processBoundFunction(avg));

        coerced = TypeCoercionUtils.processBoundFunction(sum);
        coercedArg = ((BoundFunction) coerced).child(0);
        Assertions.assertTrue(
                coercedArg.getDataType().equals(DoubleType.INSTANCE) || coercedArg.getDataType().isNumericType(),
                "The argument of AVG should be of a numeric type after type coercion."
        );
    }

    @Test
    public void testProcessSum0JsonArgument() {
        SlotReference jsonCol = new SlotReference("c_json", JsonType.INSTANCE);
        Expression coerced = TypeCoercionUtils.processBoundFunction(new Sum0(jsonCol));
        Assertions.assertEquals(DoubleType.INSTANCE, coerced.child(0).getDataType());

        SlotReference bitmapCol = new SlotReference("c_bitmap", BitmapType.INSTANCE);
        Assertions.assertThrows(AnalysisException.class,
                () -> TypeCoercionUtils.processBoundFunction(new Sum0(bitmapCol)));
    }

    @Test
    public void testGetNumResultType() {
        // Numeric type
        Assertions.assertEquals(TinyIntType.INSTANCE, TypeCoercionUtils.getNumResultType(TinyIntType.INSTANCE));
        Assertions.assertEquals(SmallIntType.INSTANCE, TypeCoercionUtils.getNumResultType(SmallIntType.INSTANCE));
        Assertions.assertEquals(IntegerType.INSTANCE, TypeCoercionUtils.getNumResultType(IntegerType.INSTANCE));
        Assertions.assertEquals(BigIntType.INSTANCE, TypeCoercionUtils.getNumResultType(BigIntType.INSTANCE));
        Assertions.assertEquals(LargeIntType.INSTANCE, TypeCoercionUtils.getNumResultType(LargeIntType.INSTANCE));
        Assertions.assertEquals(FloatType.INSTANCE, TypeCoercionUtils.getNumResultType(FloatType.INSTANCE));
        Assertions.assertEquals(DoubleType.INSTANCE, TypeCoercionUtils.getNumResultType(DoubleType.INSTANCE));
        Assertions.assertEquals(DecimalV3Type.INSTANCE, TypeCoercionUtils.getNumResultType(DecimalV3Type.INSTANCE));
        // Null type
        Assertions.assertEquals(TinyIntType.INSTANCE, TypeCoercionUtils.getNumResultType(NullType.INSTANCE));
        // Boolean type
        Assertions.assertEquals(TinyIntType.INSTANCE, TypeCoercionUtils.getNumResultType(BooleanType.INSTANCE));
        // Date like type
        Assertions.assertEquals(BigIntType.INSTANCE, TypeCoercionUtils.getNumResultType(DateType.INSTANCE));
        Assertions.assertEquals(BigIntType.INSTANCE, TypeCoercionUtils.getNumResultType(DateV2Type.INSTANCE));
        Assertions.assertEquals(BigIntType.INSTANCE, TypeCoercionUtils.getNumResultType(DateTimeType.INSTANCE));
        Assertions.assertEquals(BigIntType.INSTANCE, TypeCoercionUtils.getNumResultType(DateTimeV2Type.SYSTEM_DEFAULT));
        // String like type
        Assertions.assertEquals(DoubleType.INSTANCE, TypeCoercionUtils.getNumResultType(StringType.INSTANCE));
        Assertions.assertEquals(DoubleType.INSTANCE, TypeCoercionUtils.getNumResultType(VarcharType.SYSTEM_DEFAULT));
        Assertions.assertEquals(DoubleType.INSTANCE, TypeCoercionUtils.getNumResultType(CharType.SYSTEM_DEFAULT));
        // Hll type
        Assertions.assertEquals(DoubleType.INSTANCE, TypeCoercionUtils.getNumResultType(HllType.INSTANCE));
        // Time type
        Assertions.assertEquals(DoubleType.INSTANCE, TypeCoercionUtils.getNumResultType(TimeV2Type.SYSTEM_DEFAULT));
        // Json
        Assertions.assertEquals(DoubleType.INSTANCE, TypeCoercionUtils.getNumResultType(JsonType.INSTANCE));
        // Other
        Assertions.assertThrows(AnalysisException.class, () -> TypeCoercionUtils.getNumResultType(BitmapType.INSTANCE));
        Assertions.assertThrows(AnalysisException.class, () -> TypeCoercionUtils.getNumResultType(ArrayType.SYSTEM_DEFAULT));
        Assertions.assertThrows(AnalysisException.class, () -> TypeCoercionUtils.getNumResultType(MapType.SYSTEM_DEFAULT));
        Assertions.assertThrows(AnalysisException.class, () -> TypeCoercionUtils.getNumResultType(StructType.SYSTEM_DEFAULT));
        Assertions.assertThrows(AnalysisException.class, () -> TypeCoercionUtils.getNumResultType(QuantileStateType.INSTANCE));
    }
}
