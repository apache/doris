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

package org.apache.doris.nereids.rules.expression;

import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.CastException;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRule;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.rules.expression.rules.SimplifyConditionalFunction;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.executable.DateTimeArithmetic;
import org.apache.doris.nereids.trees.expressions.functions.executable.DateTimeExtractAndTransform;
import org.apache.doris.nereids.trees.expressions.functions.executable.TimeRoundSeries;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Acos;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Acosh;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AppendTrailingCharIfAbsent;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Asin;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Asinh;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Atan;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Atanh;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Bin;
import org.apache.doris.nereids.trees.expressions.functions.scalar.BitCount;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cbrt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Ceil;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CharacterLength;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ConvertTz;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cos;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cosh;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Csc;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DateFormat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DateTrunc;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DayHourAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DaySecondAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Degrees;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Dexp;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Dlog10;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Dsqrt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Even;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Exp;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Floor;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Fmod;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.HoursAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Left;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Ln;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Locate;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Log;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Log10;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Log2;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MicroSecondsAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MilliSecondsAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MinuteSecondAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MinutesAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MonthsBetween;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NextDay;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Overlay;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Power;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Radians;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ReplaceEmpty;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Right;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Round;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sec;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SecondMicrosecondAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SecondsAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ShortCircuitIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sign;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sin;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sinh;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Soundex;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sqrt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.StrToDate;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Substring;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Tan;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Tanh;
import org.apache.doris.nereids.trees.expressions.functions.scalar.TimeFormat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ToDays;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UnixTimestamp;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.ComparableLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.FloatLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.MapLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StructLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;

class FoldConstantTest extends ExpressionRewriteTestHelper {

    @Test
    void testCaseWhenFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        // assertRewriteAfterTypeCoercion("case when 1 = 2 then 1 when '1' < 2 then 2 else 3 end", "2");
        // assertRewriteAfterTypeCoercion("case when 1 = 2 then 1 when '1' > 2 then 2 end", "null");
        assertRewriteAfterTypeCoercion("case when (1 + 5) / 2 > 2 then 4  when '1' < 2 then 2 else 3 end", "4");
        assertRewriteAfterTypeCoercion("case when not 1 = 2 then 1 when '1' > 2 then 2 end", "1");
        assertRewriteAfterTypeCoercion("case when 1 = 2 then 1 when 3 in ('1',2 + 8 / 2,3,4) then 2 end", "2");
        assertRewriteAfterTypeCoercion("case when TA = 2 then 1 when 3 in ('1',2 + 8 / 2,3,4) then 2 end", "CASE  WHEN (TA = 2) THEN 1 ELSE 2 END");
        assertRewriteAfterTypeCoercion("case when TA = 2 then 5 when 3 in (2,3,4) then 2 else 4 end", "CASE  WHEN (TA = 2) THEN 5 ELSE 2 END");
        assertRewriteAfterTypeCoercion("case when TA = 2 then 1 when TB in (2,3,4) then 2 else 4 end", "CASE  WHEN (TA = 2) THEN 1 WHEN TB IN (2, 3, 4) THEN 2 ELSE 4 END");
        assertRewriteAfterTypeCoercion("case when null = 2 then 1 when 3 in (2,3,4) then 2 else 4 end", "2");
        assertRewriteAfterTypeCoercion("case when null = 2 then 1 else 4 end", "4");
        assertRewriteAfterTypeCoercion("case when null = 2 then 1 end", "null");
        assertRewriteAfterTypeCoercion("case when TA = TB then 1 when TC is null then 2 end", "CASE WHEN (TA = TB) THEN 1 WHEN TC IS NULL THEN 2 END");
        assertRewriteAfterTypeCoercion("case when a > 1 then a + 1 when a > 1 then a + 10 when a > 2 then a + 2 else a + 100 end",
                "case when a > 1 then a + 1 when a > 2 then a + 2 else a + 100 end");
        assertRewriteAfterTypeCoercion("case when a > 1 then a + 1 when a > 2 then a + 1 when a > 3 then a + 1 else a + 1 end",
                "a + 1");
        assertRewriteAfterTypeCoercion("case when a > 1 then a + 1 when a > 2 then a + 1 when a > 3 then a + 1 end",
                "case when a > 1 then a + 1 when a > 2 then a + 1 when a > 3 then a + 1 end");
        assertRewriteAfterTypeCoercion("case when null then 1 when false then 2 when a > 3 then 3 when a > 4 then 4 end",
                "case when a > 3 then 3 when a > 4 then 4 end");
        assertRewriteAfterTypeCoercion("case when null then 1 when false then 2 when a > 3 then 3 when true then 0 when a > 4 then 4 end",
                "case when a > 3 then 3 else 0 end");
        assertRewriteAfterTypeCoercion("case when true then 100 when a > 1 then a + 1 when a > 1 then a + 10 when a > 2 then a + 2 else a + 100 end",
                "100");

        // make sure the case when return datetime(6)
        Expression analyzedCaseWhen = ExpressionAnalyzer.analyzeFunction(null, null, PARSER.parseExpression(
                "case when true then cast('2025-04-17' as datetime(0)) else cast('2025-04-18 01:02:03.123456' as datetime(6)) end"));
        Assertions.assertEquals(DateTimeV2Type.of(6), analyzedCaseWhen.getDataType());
        Assertions.assertEquals(DateTimeV2Type.of(6), ((CaseWhen) analyzedCaseWhen).getWhenClauses().get(0).getResult().getDataType());
        Assertions.assertEquals(DateTimeV2Type.of(6), ((CaseWhen) analyzedCaseWhen).getDefaultValue().get().getDataType());
        Expression foldCaseWhen = executor.rewrite(analyzedCaseWhen, context);
        Assertions.assertEquals(new DateTimeV2Literal(DateTimeV2Type.of(6), "2025-04-17"), foldCaseWhen);
    }

    @Test
    void testIfFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        assertRewriteAfterTypeCoercion("if(true, a + 1,  a + 2)", "a + 1");
        assertRewriteAfterTypeCoercion("if(false, a + 1,  a + 2)", "a + 2");
        assertRewriteAfterTypeCoercion("if(b > 0, a + 100,  a + 100)", "a + 100");

        // NaNs of opposite signs are different branches, signbit() tells them apart
        SlotReference condition = SlotReference.of("c", BooleanType.INSTANCE);
        DoubleLiteral positiveNan = new DoubleLiteral(Double.NaN);
        DoubleLiteral negativeNan = new DoubleLiteral(Math.copySign(Double.NaN, -1.0));
        If ifNan = new If(condition, negativeNan, positiveNan);
        Assertions.assertEquals(ifNan, executor.rewrite(ifNan, context));
        CaseWhen caseWhenNan = new CaseWhen(ImmutableList.of(new WhenClause(condition, negativeNan)), positiveNan);
        Assertions.assertEquals(caseWhenNan, executor.rewrite(caseWhenNan, context));
        If ifFloatNan = new If(condition, new FloatLiteral(Math.copySign(Float.NaN, -1.0f)),
                new FloatLiteral(Float.NaN));
        Assertions.assertEquals(ifFloatNan, executor.rewrite(ifFloatNan, context));
        If ifArrayNan = new If(condition, new ArrayLiteral(ImmutableList.<Literal>of(negativeNan)),
                new ArrayLiteral(ImmutableList.<Literal>of(positiveNan)));
        Assertions.assertEquals(ifArrayNan, executor.rewrite(ifArrayNan, context));
    }

    @Test
    void testInFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        assertRewriteAfterTypeCoercion("1 in (1,2,3,4)", "true");
        // Type Coercion trans all to string.
        assertRewriteAfterTypeCoercion("3 in ('1', 2 + 8 / 2, 3, 4)", "true");
        assertRewriteAfterTypeCoercion("4 / 2 * 1 - (5 / 2) in ('1', 2 + 8 / 2, 3, 4)", "false");
        assertRewriteAfterTypeCoercion("null in ('1', 2 + 8 / 2, 3, 4)", "null");
        assertRewriteAfterTypeCoercion("3 in ('1', null, 3, 4)", "true");
        assertRewriteAfterTypeCoercion("TA in (1, null, 3, 4)", "TA in (1, null, 3, 4)");
        assertRewriteAfterTypeCoercion("IA in (IB, IC, null)", "IA in (IB, IC, null)");
    }

    @Test
    void testLogicalFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        assertRewriteAfterTypeCoercion("10 + 1 > 1 and 1 > 2", "false");
        assertRewriteAfterTypeCoercion("10 + 1 > 1 and 1 < 2", "true");
        assertRewriteAfterTypeCoercion("null + 1 > 1 and 1 < 2", "null");
        assertRewriteAfterTypeCoercion("10 < 3 and 1 > 2", "false");
        assertRewriteAfterTypeCoercion("6 / 2 - 10 * (6 + 1) > 2 and 10 > 3 and 1 > 2", "false");

        assertRewriteAfterTypeCoercion("10 + 1 > 1 or 1 > 2", "true");
        assertRewriteAfterTypeCoercion("null + 1 > 1 or 1 > 2", "null");
        assertRewriteAfterTypeCoercion("6 / 2 - 10 * (6 + 1) > 2 or 10 > 3 or 1 > 2", "true");

        assertRewriteAfterTypeCoercion("(1 > 5 and 8 < 10 or 1 = 3) or (1 > 8 + 9 / (10 * 2) or ( 10 = 3))", "false");
        assertRewriteAfterTypeCoercion("(TA > 1 and 8 < 10 or 1 = 3) or (1 > 3 or ( 10 = 3))", "TA > 1");

        assertRewriteAfterTypeCoercion("false or false", "false");
        assertRewriteAfterTypeCoercion("false or true", "true");
        assertRewriteAfterTypeCoercion("true or false", "true");
        assertRewriteAfterTypeCoercion("true or true", "true");

        assertRewriteAfterTypeCoercion("true and true", "true");
        assertRewriteAfterTypeCoercion("false and true", "false");
        assertRewriteAfterTypeCoercion("true and false", "false");
        assertRewriteAfterTypeCoercion("false and false", "false");

        assertRewriteAfterTypeCoercion("true and null", "null");
        assertRewriteAfterTypeCoercion("false and null", "false");
        assertRewriteAfterTypeCoercion("null and IA is null", "null and IA is null");
        assertRewriteAfterTypeCoercion("true or null", "true");
        assertRewriteAfterTypeCoercion("false or null", "null");
        assertRewriteAfterTypeCoercion("null or IA is null", "null or IA is null");

        assertRewriteAfterTypeCoercion("null and null", "null");
        assertRewriteAfterTypeCoercion("null or null", "null");

    }

    @Test
    void testIsNullFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        assertRewriteAfterTypeCoercion("100 is null", "false");
        assertRewriteAfterTypeCoercion("null is null", "true");
        assertRewriteAfterTypeCoercion("null is not null", "false");
        assertRewriteAfterTypeCoercion("100 is not null", "true");
        assertRewriteAfterTypeCoercion("IA is not null", "IA is not null");
        assertRewriteAfterTypeCoercion("IA is null", "IA is null");
    }

    @Test
    void testNotPredicateFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        assertRewriteAfterTypeCoercion("not 1 > 2", "true");
        assertRewriteAfterTypeCoercion("not null + 1 > 2", "null");
        assertRewriteAfterTypeCoercion("not (1 + 5) / 2 + (10 - 1) * 3 > 3 * 5 + 1", "false");
    }

    @Test
    void testCastFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));

        // cast '1' as tinyint
        Cast c = new Cast(Literal.of("1"), TinyIntType.INSTANCE);
        Expression rewritten = executor.rewrite(c, context);
        Literal expected = Literal.of((byte) 1);
        Assertions.assertEquals(rewritten, expected);

        // VARIANT values do not have an FE literal representation and must be evaluated by BE.
        Cast timestampNsToVariant = new Cast(
                new TimeStampNsLiteral("2024-02-29 12:34:56.123456789"), VariantType.INSTANCE);
        rewritten = executor.rewrite(timestampNsToVariant, context);
        Assertions.assertEquals(timestampNsToVariant, rewritten);

        Cast integerToVariant = new Cast(new IntegerLiteral(1), VariantType.INSTANCE);
        rewritten = executor.rewrite(integerToVariant, context);
        Assertions.assertEquals(integerToVariant, rewritten);

        Cast timestampNsToDouble = new Cast(timestampNsToVariant.child(), DoubleType.INSTANCE);
        rewritten = executor.rewrite(timestampNsToDouble, context);
        Assertions.assertEquals(new DoubleLiteral(20240229123456D), rewritten);
    }

    @Test
    void testCastVarBinaryToStringFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));

        // BE keeps the bytes of a VARBINARY cast to a string type, so FE folds to those bytes, not to
        // their hex text '616263'.
        VarBinaryLiteral abc = new VarBinaryLiteral("abc".getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals(new StringLiteral("abc"),
                executor.rewrite(new Cast(abc, StringType.INSTANCE), context));
        Assertions.assertEquals(new VarcharLiteral("abc", 16),
                executor.rewrite(new Cast(abc, VarcharType.createVarcharType(16)), context));
        VarBinaryLiteral multiByte = new VarBinaryLiteral("中文".getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals(new StringLiteral("中文"),
                executor.rewrite(new Cast(multiByte, StringType.INSTANCE), context));

        // 0xFF is not valid UTF-8, so no FE string literal carries it; the cast is left for BE.
        Cast notUtf8 = new Cast(new VarBinaryLiteral(new byte[] {(byte) 0xFF}), StringType.INSTANCE);
        Assertions.assertEquals(notUtf8, executor.rewrite(notUtf8, context));

        // FE does not evaluate a NUL byte or a supplementary character like BE: a string comparison takes the
        // bytes after a NUL for padding, and VARCHAR(n) truncation splits U+1F600 into a lone surrogate. Those
        // casts are left for BE as well.
        Cast withNul = new Cast(new VarBinaryLiteral(new byte[] {'a', 0, 'b'}), StringType.INSTANCE);
        Assertions.assertEquals(withNul, executor.rewrite(withNul, context));
        VarBinaryLiteral grinningFace = new VarBinaryLiteral(
                new byte[] {(byte) 0xF0, (byte) 0x9F, (byte) 0x98, (byte) 0x80});
        Cast supplementary = new Cast(grinningFace, VarcharType.createVarcharType(1));
        Assertions.assertEquals(supplementary, executor.rewrite(supplementary, context));
    }

    @Test
    void testFoldDate() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
            bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));

        HoursAdd hoursAdd = new HoursAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1), 0),
                new IntegerLiteral(1));
        Expression rewritten = executor.rewrite(hoursAdd, context);
        Assertions.assertEquals(new DateTimeV2Literal("0001-01-01 02:01:01"), rewritten);
        // fail to fold, because the result is out of range
        hoursAdd = new HoursAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 1, 1), 0),
                new IntegerLiteral(24));
        rewritten = executor.rewrite(hoursAdd, context);
        Assertions.assertEquals(hoursAdd, rewritten);
        hoursAdd = new HoursAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 1, 1, 1), 0),
                new IntegerLiteral(-25));
        rewritten = executor.rewrite(hoursAdd, context);
        Assertions.assertEquals(hoursAdd, rewritten);

        MinutesAdd minutesAdd = new MinutesAdd(
                        DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1), 0),
                        new BigIntLiteral(1));
        rewritten = executor.rewrite(minutesAdd, context);
        Assertions.assertEquals(new DateTimeV2Literal("0001-01-01 01:02:01"), rewritten);
        // fail to fold, because the result is out of range
        minutesAdd = new MinutesAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 1), 0),
                new BigIntLiteral(1440));
        rewritten = executor.rewrite(minutesAdd, context);
        Assertions.assertEquals(minutesAdd, rewritten);
        minutesAdd = new MinutesAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 0, 1, 1), 0),
                new BigIntLiteral(-2));
        rewritten = executor.rewrite(minutesAdd, context);
        Assertions.assertEquals(minutesAdd, rewritten);

        SecondsAdd secondsAdd = new SecondsAdd(
                        DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1), 0),
                        new BigIntLiteral(1));
        rewritten = executor.rewrite(secondsAdd, context);
        Assertions.assertEquals(new DateTimeV2Literal("0001-01-01 01:01:02"), rewritten);
        // fail to fold, because the result is out of range
        secondsAdd = new SecondsAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 59), 0),
                new BigIntLiteral(86400));
        rewritten = executor.rewrite(secondsAdd, context);
        Assertions.assertEquals(secondsAdd, rewritten);
        secondsAdd = new SecondsAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 0, 1, 1), 0),
                new BigIntLiteral(-61000));
        rewritten = executor.rewrite(secondsAdd, context);
        Assertions.assertEquals(secondsAdd, rewritten);

        MilliSecondsAdd millisecondsAdd = new MilliSecondsAdd(
                        DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)), new BigIntLiteral(1));
        rewritten = executor.rewrite(millisecondsAdd, context);
        Assertions.assertEquals(
                new DateTimeV2Literal(DateTimeV2Type.of(6), "0001-01-01 01:01:01.001000"), rewritten);
        // fail to fold, because the result is out of range
        millisecondsAdd = new MilliSecondsAdd(
                        DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 59)),
                        new BigIntLiteral(86400000));
        rewritten = executor.rewrite(millisecondsAdd, context);
        Assertions.assertEquals(millisecondsAdd, rewritten);
        millisecondsAdd = new MilliSecondsAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 0, 1, 1)),
                        new BigIntLiteral(-61000000000000L));
        rewritten = executor.rewrite(millisecondsAdd, context);
        Assertions.assertEquals(millisecondsAdd, rewritten);

        MicroSecondsAdd microsecondsAdd = new MicroSecondsAdd(
                        DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)), new BigIntLiteral(1));
        rewritten = executor.rewrite(microsecondsAdd, context);
        Assertions.assertEquals(new DateTimeV2Literal("0001-01-01 01:01:01.000001"), rewritten);
        // fail to fold, because the result is out of range
        microsecondsAdd = new MicroSecondsAdd(
                        DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 59)),
                        new BigIntLiteral(86400000000L));
        rewritten = executor.rewrite(microsecondsAdd, context);
        Assertions.assertEquals(microsecondsAdd, rewritten);
        microsecondsAdd = new MicroSecondsAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 0, 1, 1)),
                        new BigIntLiteral(-61000000000000L));
        rewritten = executor.rewrite(microsecondsAdd, context);
        Assertions.assertEquals(microsecondsAdd, rewritten);

        ToDays toDays = new ToDays(DateV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)));
        rewritten = executor.rewrite(toDays, context);
        Assertions.assertEquals(new IntegerLiteral(366), rewritten);
        toDays = new ToDays(DateV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 1, 1, 1)));
        rewritten = executor.rewrite(toDays, context);
        Assertions.assertEquals(new IntegerLiteral(3652424), rewritten);

        MonthsBetween monthsBetween = new MonthsBetween(
                        DateV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)),
                        DateV2Literal.fromJavaDateType(LocalDateTime.of(2, 2, 1, 1, 1, 1)));
        rewritten = executor.rewrite(monthsBetween, context);
        Assertions.assertEquals(new DoubleLiteral(-13.0), rewritten);
        monthsBetween = new MonthsBetween(DateV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)),
                        DateV2Literal.fromJavaDateType(LocalDateTime.of(2, 2, 1, 1, 1, 1)), BooleanLiteral.FALSE);
        rewritten = executor.rewrite(monthsBetween, context);
        Assertions.assertEquals(new DoubleLiteral(-13.0), rewritten);
        monthsBetween = new MonthsBetween(DateV2Literal.fromJavaDateType(LocalDateTime.of(2024, 3, 31, 1, 1, 1)),
                        DateV2Literal.fromJavaDateType(LocalDateTime.of(2024, 2, 29, 1, 1, 1)));
        rewritten = executor.rewrite(monthsBetween, context);
        Assertions.assertEquals(new DoubleLiteral(1.0), rewritten);
        NextDay nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2020, 1, 28, 1, 1, 1)),
                        StringLiteral.of("MON"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2020-02-03"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2020, 1, 31, 1, 1, 1)),
                        StringLiteral.of("SAT"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2020-02-01"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2020, 12, 28, 1, 1, 1)),
                        StringLiteral.of("FRI"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2021-01-01"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2020, 12, 31, 1, 1, 1)),
                        StringLiteral.of("THU"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2021-01-07"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2020, 2, 27, 1, 1, 1)),
                        StringLiteral.of("SAT"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2020-02-29"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2020, 2, 29, 1, 1, 1)),
                        StringLiteral.of("MON"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2020-03-02"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2019, 2, 26, 1, 1, 1)),
                        StringLiteral.of("THU"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2019-02-28"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2019, 2, 28, 1, 1, 1)),
                        StringLiteral.of("SUN"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2019-03-03"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2020, 4, 29, 1, 1, 1)),
                        StringLiteral.of("FRI"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2020-05-01"), rewritten);
        nextDay = new NextDay(DateV2Literal.fromJavaDateType(LocalDateTime.of(2020, 5, 31, 1, 1, 1)),
                        StringLiteral.of("MON"));
        rewritten = executor.rewrite(nextDay, context);
        Assertions.assertEquals(new DateV2Literal("2020-06-01"), rewritten);

        DaySecondAdd daySecondAdd = new DaySecondAdd(
                DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1), 0),
                new VarcharLiteral("1 1:1:1"));
        rewritten = executor.rewrite(daySecondAdd, context);
        Assertions.assertEquals(new DateTimeV2Literal("0001-01-02 02:02:02"), rewritten);
        // fail to fold, because the result is out of range
        daySecondAdd = new DaySecondAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 1), 0),
                new VarcharLiteral("1 1:1:1"));
        rewritten = executor.rewrite(daySecondAdd, context);
        Assertions.assertEquals(daySecondAdd, rewritten);
        daySecondAdd = new DaySecondAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 0, 1, 1), 0),
                new VarcharLiteral("-1 -1:1:1"));
        rewritten = executor.rewrite(daySecondAdd, context);
        Assertions.assertEquals(daySecondAdd, rewritten);

        DayHourAdd dayHourAdd = new DayHourAdd(
                DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1), 0),
                new VarcharLiteral("1 1"));
        rewritten = executor.rewrite(dayHourAdd, context);
        Assertions.assertEquals(new DateTimeV2Literal("0001-01-02 02:01:01"), rewritten);
        // fail to fold, because the result is out of range
        dayHourAdd = new DayHourAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 1), 0),
                new VarcharLiteral("1 1"));
        rewritten = executor.rewrite(dayHourAdd, context);
        Assertions.assertEquals(dayHourAdd, rewritten);
        dayHourAdd = new DayHourAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 0, 1, 1), 0),
                new VarcharLiteral("-1 -1"));
        rewritten = executor.rewrite(dayHourAdd, context);
        Assertions.assertEquals(dayHourAdd, rewritten);

        MinuteSecondAdd minuteSecondAdd = new MinuteSecondAdd(
                DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1), 0),
                new VarcharLiteral("1:1"));
        rewritten = executor.rewrite(minuteSecondAdd, context);
        Assertions.assertEquals(new DateTimeV2Literal("0001-01-01 01:02:02"), rewritten);
        // fail to fold, because the result is out of range
        minuteSecondAdd = new MinuteSecondAdd(
                    DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 1), 0),
                    new VarcharLiteral("3:1"));
        rewritten = executor.rewrite(minuteSecondAdd, context);
        Assertions.assertEquals(minuteSecondAdd, rewritten);
        minuteSecondAdd = new MinuteSecondAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 0, 1, 1), 0),
                new VarcharLiteral("-2:-1"));
        rewritten = executor.rewrite(minuteSecondAdd, context);
        Assertions.assertEquals(minuteSecondAdd, rewritten);

        SecondMicrosecondAdd secondMicrosecondAdd = new SecondMicrosecondAdd(
                DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1), 6),
                new VarcharLiteral("1.123456"));
        rewritten = executor.rewrite(secondMicrosecondAdd, context);
        Assertions.assertEquals(new DateTimeV2Literal("0001-01-01 01:01:02.123456"), rewritten);
        // fail to fold, because the result is out of range
        secondMicrosecondAdd = new SecondMicrosecondAdd(
                    DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 1), 6),
                    new VarcharLiteral("59.123456"));
        rewritten = executor.rewrite(secondMicrosecondAdd, context);
        Assertions.assertEquals(secondMicrosecondAdd, rewritten);
        secondMicrosecondAdd = new SecondMicrosecondAdd(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(0, 1, 1, 0, 1, 1), 6),
                new VarcharLiteral("-600.123456"));
        rewritten = executor.rewrite(secondMicrosecondAdd, context);
        Assertions.assertEquals(secondMicrosecondAdd, rewritten);
    }

    @Test
    void testFoldString() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        ConvertTz c = new ConvertTz(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)),
                StringLiteral.of("Asia/Shanghai"), StringLiteral.of("GMT"));
        Expression rewritten = executor.rewrite(c, context);
        Assertions.assertTrue(new DateTimeV2Literal("0000-12-31 16:55:18.000000").compareTo((ComparableLiteral) rewritten) == 0);
        c = new ConvertTz(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000)),
                        StringLiteral.of("Pacific/Galapagos"), StringLiteral.of("Pacific/Galapagos"));
        rewritten = executor.rewrite(c, context);
        Assertions.assertTrue(new DateTimeV2Literal("9999-12-31 23:59:59.999999").compareTo((ComparableLiteral) rewritten) == 0);

        DateFormat d = new DateFormat(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)),
                        StringLiteral.of("%y %m %d"));
        rewritten = executor.rewrite(d, context);
        Assertions.assertEquals(new VarcharLiteral("01 01 01"), rewritten);
        d = new DateFormat(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)),
                        StringLiteral.of("%y %m %d"));
        rewritten = executor.rewrite(d, context);
        Assertions.assertEquals(new VarcharLiteral("01 01 01"), rewritten);

        TimeStampNsLiteral timestampNs = new TimeStampNsLiteral("2024-02-29 12:34:56.123456789");
        d = new DateFormat(timestampNs, StringLiteral.of("%Y-%m-%d %H:%i:%s.%f|%n"));
        rewritten = executor.rewrite(d, context);
        Assertions.assertEquals(new VarcharLiteral("2024-02-29 12:34:56.123456|123456789"), rewritten);

        TimeFormat timeFormat = new TimeFormat(timestampNs, StringLiteral.of("%H:%i:%s.%f|%n"));
        rewritten = executor.rewrite(timeFormat, context);
        Assertions.assertEquals(new VarcharLiteral("12:34:56.123456|123456789"), rewritten);

        DateTimeV2Literal dateTimeV2 = new DateTimeV2Literal("2024-02-29 12:34:56.123456");
        d = new DateFormat(dateTimeV2, StringLiteral.of("%f|%n"));
        rewritten = executor.rewrite(d, context);
        Assertions.assertEquals(new VarcharLiteral("123456|123456000"), rewritten);

        timeFormat = new TimeFormat(dateTimeV2, StringLiteral.of("%f|%n"));
        rewritten = executor.rewrite(timeFormat, context);
        Assertions.assertEquals(new VarcharLiteral("123456|123456000"), rewritten);

        timeFormat = new TimeFormat(new TimeV2Literal("12:34:56.123456"), StringLiteral.of("%f|%n"));
        rewritten = executor.rewrite(timeFormat, context);
        Assertions.assertEquals(new VarcharLiteral("123456|123456000"), rewritten);

        d = new DateFormat(new DateTimeV2Literal(DateTimeV2Type.of(3), "2024-02-29 12:34:56.123"),
                StringLiteral.of("%n"));
        rewritten = executor.rewrite(d, context);
        Assertions.assertEquals(new VarcharLiteral("123000000"), rewritten);

        timeFormat = new TimeFormat(new TimeV2Literal("12:34:56"), StringLiteral.of("%n"));
        rewritten = executor.rewrite(timeFormat, context);
        Assertions.assertEquals(new VarcharLiteral("000000000"), rewritten);

        d = new DateFormat(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)),
                        StringLiteral.of(StringUtils.repeat("s", 128) + " "));
        rewritten = executor.rewrite(d, context);
        // Overlength output (>100 chars) is not folded
        Assertions.assertEquals(d, rewritten);

        DateTrunc t = new DateTrunc(DateTimeV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)),
                StringLiteral.of("week"));
        rewritten = executor.rewrite(t, context);
        Assertions.assertTrue(((ComparableLiteral) rewritten).compareTo(new DateTimeV2Literal("0001-01-01 00:00:00.000000")) == 0);
        t = new DateTrunc(DateV2Literal.fromJavaDateType(LocalDateTime.of(1, 1, 1, 1, 1, 1)),
                StringLiteral.of("week"));
        rewritten = executor.rewrite(t, context);
        Assertions.assertEquals(new DateV2Literal("0001-01-01"), rewritten);

        FromUnixtime f = new FromUnixtime(BigIntLiteral.of(123456789L), StringLiteral.of("%y %m %d"));
        rewritten = executor.rewrite(f, context);
        Assertions.assertEquals(new VarcharLiteral("73 11 30"), rewritten);

        f = new FromUnixtime(DecimalLiteral.of(new BigDecimal("1761548288.100000")));
        rewritten = executor.rewrite(f, context);
        Assertions.assertEquals(new VarcharLiteral("2025-10-27 14:58:08.100000"), rewritten);

        f = new FromUnixtime(DecimalV3Literal.of(new BigDecimal("1761548288.100000")));
        rewritten = executor.rewrite(f, context);
        Assertions.assertEquals(new VarcharLiteral("2025-10-27 14:58:08.100000"), rewritten);

        f = new FromUnixtime(DecimalV3Literal.of(new BigDecimal("1761548288.123456789")),
                StringLiteral.of("%Y-%m-%d %H:%i:%s.%f"));
        rewritten = executor.rewrite(f, context);
        Assertions.assertEquals(new VarcharLiteral("2025-10-27 14:58:08.123457"), rewritten);

        f = new FromUnixtime(DecimalV3Literal.of(new BigDecimal("1761548288.123456789")),
                StringLiteral.of("%n"));
        rewritten = executor.rewrite(f, context);
        Assertions.assertEquals(new VarcharLiteral("123456789"), rewritten);

        f = new FromUnixtime(DecimalV3Literal.of(new BigDecimal("0.999999500")),
                StringLiteral.of("%s.%f"));
        rewritten = executor.rewrite(f, context);
        Assertions.assertEquals(new VarcharLiteral("01.000000"), rewritten);

        f = new FromUnixtime(DecimalV3Literal.of(new BigDecimal("0.999999500")),
                StringLiteral.of("%s.%n"));
        rewritten = executor.rewrite(f, context);
        Assertions.assertEquals(new VarcharLiteral("00.999999500"), rewritten);

        UnixTimestamp ut = new UnixTimestamp(StringLiteral.of("2021-11-11"), StringLiteral.of("%Y-%m-%d"));
        rewritten = executor.rewrite(ut, context);
        Assertions.assertEquals(new DecimalV3Literal(DecimalV3Type.createDecimalV3TypeNoCheck(18, 6),
                        new BigDecimal("1636560000.000000")), rewritten);

        StrToDate sd = new StrToDate(StringLiteral.of("2021-11-11"), StringLiteral.of("%Y-%m-%d"));
        rewritten = executor.rewrite(sd, context);
        Assertions.assertEquals(new DateV2Literal("2021-11-11"), rewritten);

        // test %T.%f format (combination of 24-hour time and microseconds)
        StrToDate sdTf = new StrToDate(StringLiteral.of("2026-01-28 11:32:47.000000"),
                StringLiteral.of("%Y-%m-%d %T.%f"));
        rewritten = executor.rewrite(sdTf, context);
        Assertions.assertEquals(new DateTimeV2Literal(DateTimeV2Type.of(6),
                2026, 1, 28, 11, 32, 47, 0), rewritten);

        StrToDate sdTf2 = new StrToDate(StringLiteral.of("2026-01-28 11:32:47.123456"),
                StringLiteral.of("%Y-%m-%d %T.%f"));
        rewritten = executor.rewrite(sdTf2, context);
        Assertions.assertEquals(new DateTimeV2Literal(DateTimeV2Type.of(6),
                2026, 1, 28, 11, 32, 47, 123456), rewritten);

        AppendTrailingCharIfAbsent a = new AppendTrailingCharIfAbsent(StringLiteral.of("1"), StringLiteral.of("3"));
        rewritten = executor.rewrite(a, context);
        Assertions.assertEquals(new StringLiteral("13"), rewritten);

        Left left = new Left(StringLiteral.of("hello world"), IntegerLiteral.of(5));
        rewritten = executor.rewrite(left, context);
        Assertions.assertEquals(new StringLiteral("hello"), rewritten);
        left = new Left(StringLiteral.of("test"), IntegerLiteral.of(10));
        rewritten = executor.rewrite(left, context);
        Assertions.assertEquals(new StringLiteral("test"), rewritten);
        left = new Left(StringLiteral.of("data"), IntegerLiteral.of(0));
        rewritten = executor.rewrite(left, context);
        Assertions.assertEquals(new StringLiteral(""), rewritten);
        left = new Left(StringLiteral.of("data"), IntegerLiteral.of(-3));
        rewritten = executor.rewrite(left, context);
        Assertions.assertEquals(new StringLiteral(""), rewritten);

        Right right = new Right(StringLiteral.of("hello world"), IntegerLiteral.of(5));
        rewritten = executor.rewrite(right, context);
        Assertions.assertEquals(new StringLiteral("world"), rewritten);
        right = new Right(StringLiteral.of("test"), IntegerLiteral.of(10));
        rewritten = executor.rewrite(right, context);
        Assertions.assertEquals(new StringLiteral("test"), rewritten);
        right = new Right(StringLiteral.of("data"), IntegerLiteral.of(0));
        rewritten = executor.rewrite(right, context);
        Assertions.assertEquals(new StringLiteral(""), rewritten);
        right = new Right(StringLiteral.of("data"), IntegerLiteral.of(-3));
        rewritten = executor.rewrite(right, context);
        Assertions.assertEquals(new StringLiteral("ta"), rewritten);

        Substring substr = new Substring(
                StringLiteral.of("database"),
                IntegerLiteral.of(1),
                IntegerLiteral.of(4)
        );
        rewritten = executor.rewrite(substr, context);
        Assertions.assertEquals(new StringLiteral("data"), rewritten);
        substr = new Substring(
            StringLiteral.of("database"),
                IntegerLiteral.of(-4),
                IntegerLiteral.of(4)
        );
        rewritten = executor.rewrite(substr, context);
        Assertions.assertEquals(new StringLiteral("base"), rewritten);
        substr = new Substring(
                StringLiteral.of("example"),
                IntegerLiteral.of(3),
                IntegerLiteral.of(10)
        );
        rewritten = executor.rewrite(substr, context);
        Assertions.assertEquals(new StringLiteral("ample"), rewritten);

        Locate locate = new Locate(
                StringLiteral.of("world"),
                StringLiteral.of("hello world")
        );
        rewritten = executor.rewrite(locate, context);
        Assertions.assertEquals(new IntegerLiteral(7), rewritten);
        locate = new Locate(
                StringLiteral.of("test"),
                StringLiteral.of("hello world")
        );
        rewritten = executor.rewrite(locate, context);
        Assertions.assertEquals(new IntegerLiteral(0), rewritten);
        locate = new Locate(
                StringLiteral.of("l"),
                StringLiteral.of("hello world"),
                IntegerLiteral.of(3)
        );
        rewritten = executor.rewrite(locate, context);
        Assertions.assertEquals(new IntegerLiteral(3), rewritten);

        CharacterLength len = new CharacterLength(StringLiteral.of("hello"));
        rewritten = executor.rewrite(len, context);
        Assertions.assertEquals(new IntegerLiteral(5), rewritten);
        len = new CharacterLength(StringLiteral.of(""));
        rewritten = executor.rewrite(len, context);
        Assertions.assertEquals(new IntegerLiteral(0), rewritten);
        len = new CharacterLength(StringLiteral.of("😊"));
        rewritten = executor.rewrite(len, context);
        Assertions.assertEquals(new IntegerLiteral(1), rewritten);

        Overlay overlay = new Overlay(
                StringLiteral.of("snow"),
                IntegerLiteral.of(2),
                IntegerLiteral.of(2),
                StringLiteral.of("new")
        );
        rewritten = executor.rewrite(overlay, context);
        Assertions.assertEquals(new StringLiteral("sneww"), rewritten);
        overlay = new Overlay(
                StringLiteral.of("snow"),
                IntegerLiteral.of(2),
                IntegerLiteral.of(0),
                StringLiteral.of("n")
        );
        rewritten = executor.rewrite(overlay, context);
        Assertions.assertEquals(new StringLiteral("snnow"), rewritten);
        overlay = new Overlay(
                StringLiteral.of("snow"),
                IntegerLiteral.of(2),
                IntegerLiteral.of(-1),
                StringLiteral.of("n")
        );
        rewritten = executor.rewrite(overlay, context);
        Assertions.assertEquals(new StringLiteral("sn"), rewritten);
        overlay = new Overlay(
                StringLiteral.of("snow"),
                IntegerLiteral.of(-1),
                IntegerLiteral.of(3),
                StringLiteral.of("n")
        );
        rewritten = executor.rewrite(overlay, context);
        Assertions.assertEquals(new StringLiteral("snow"), rewritten);

        ReplaceEmpty replace = new ReplaceEmpty(
                StringLiteral.of(""),
                StringLiteral.of(""),
                StringLiteral.of("default")
        );
        rewritten = executor.rewrite(replace, context);
        Assertions.assertEquals(new StringLiteral("default"), rewritten);

        Soundex soundex = new Soundex(StringLiteral.of("Ashcraft"));
        rewritten = executor.rewrite(soundex, context);
        Assertions.assertEquals(new StringLiteral("A261"), rewritten);
        soundex = new Soundex(StringLiteral.of("Robert"));
        rewritten = executor.rewrite(soundex, context);
        Assertions.assertEquals(new StringLiteral("R163"), rewritten);
        soundex = new Soundex(StringLiteral.of("R@bert"));
        rewritten = executor.rewrite(soundex, context);
        Assertions.assertEquals(new StringLiteral("R163"), rewritten);
        soundex = new Soundex(StringLiteral.of("Honeyman"));
        rewritten = executor.rewrite(soundex, context);
        Assertions.assertEquals(new StringLiteral("H555"), rewritten);
        soundex = new Soundex(StringLiteral.of("Apache Doris你好"));
        rewritten = executor.rewrite(soundex, context);
        Assertions.assertEquals(new StringLiteral("A123"), rewritten);
        soundex = new Soundex(StringLiteral.of(""));
        rewritten = executor.rewrite(soundex, context);
        Assertions.assertEquals(new StringLiteral(""), rewritten);

        Assertions.assertThrows(NotSupportedException.class, () -> {
            Soundex soundexThrow = new Soundex(new StringLiteral("Doris你好"));
            executor.rewrite(soundexThrow, context);
        }, "soundex only supports ASCII");
    }

    @Test
    void testFloatingRoundingRejectsInvalidConstantScaleDuringAnalysis() {
        DoubleLiteral value = new DoubleLiteral(1.0);
        for (int scale : new int[] {Short.MIN_VALUE - 1, Short.MAX_VALUE + 1}) {
            IntegerLiteral literal = new IntegerLiteral(scale);
            for (BoundFunction call : ImmutableList.of(
                    new Round(value, literal), new Ceil(value, literal), new Floor(value, literal))) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> TypeCoercionUtils.processBoundFunction(call));
                Assertions.assertTrue(error.getMessage().contains("out of bound: " + scale));
            }
        }
        Assertions.assertThrows(AnalysisException.class, () -> TypeCoercionUtils.processBoundFunction(
                new Round(value, new Cast(new StringLiteral("-32769"), IntegerType.INSTANCE))));
        Assertions.assertDoesNotThrow(() -> TypeCoercionUtils.processBoundFunction(
                new Round(value, new SlotReference("scale", IntegerType.INSTANCE))));
        Assertions.assertDoesNotThrow(() -> TypeCoercionUtils.processBoundFunction(
                new Round(value, new Cast(new StringLiteral("invalid"), IntegerType.INSTANCE, true, true))));
        Assertions.assertDoesNotThrow(() -> TypeCoercionUtils.processBoundFunction(
                new Round(value, new Cast(new Soundex(new StringLiteral("Doris你好")), IntegerType.INSTANCE))));
    }

    @Test
    void testFloatingRoundingLeavesInvalidScaleForBe() {
        DoubleLiteral value = new DoubleLiteral(1.0);
        for (int scale : new int[] {Short.MIN_VALUE - 1, Short.MAX_VALUE + 1}) {
            IntegerLiteral invalid = new IntegerLiteral(scale);
            for (Expression call : ImmutableList.of(
                    new Round(value, invalid), new Ceil(value, invalid), new Floor(value, invalid))) {
                Assertions.assertEquals(call, FoldConstantRuleOnFE.evaluateWithoutContext(call));
            }
        }
        Assertions.assertEquals(new DoubleLiteral(0.0), FoldConstantRuleOnFE.evaluateWithoutContext(
                new Round(value, new IntegerLiteral(Short.MIN_VALUE))));
        Assertions.assertEquals(value, FoldConstantRuleOnFE.evaluateWithoutContext(
                new Round(value, new IntegerLiteral(Short.MAX_VALUE))));
    }

    @Test
    void testleFoldNumeric() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
            bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        Coalesce c = new Coalesce(new NullLiteral(), new NullLiteral());
        Expression rewritten = executor.rewrite(c, context);
        Assertions.assertEquals(new NullLiteral(), rewritten);
        c = new Coalesce(new NullLiteral(), new IntegerLiteral(1));
        rewritten = executor.rewrite(c, context);
        Assertions.assertEquals(new IntegerLiteral(1), rewritten);
        c = new Coalesce(new IntegerLiteral(3), new IntegerLiteral(5));
        rewritten = executor.rewrite(c, context);
        Assertions.assertEquals(new IntegerLiteral(3), rewritten);

        Round round = new Round(new DoubleLiteral(3.4d));
        rewritten = executor.rewrite(round, context);
        Assertions.assertEquals(new DoubleLiteral(3d), rewritten);
        round = new Round(new DoubleLiteral(3.4d), new IntegerLiteral(5));
        rewritten = executor.rewrite(round, context);
        Assertions.assertEquals(new DoubleLiteral(3.4d), rewritten);
        round = new Round(new DoubleLiteral(3.5d));
        rewritten = executor.rewrite(round, context);
        Assertions.assertEquals(new DoubleLiteral(4d), rewritten);

        Ceil ceil = new Ceil(new DoubleLiteral(3.4d));
        rewritten = executor.rewrite(ceil, context);
        Assertions.assertEquals(new DoubleLiteral(4d), rewritten);
        ceil = new Ceil(new DoubleLiteral(3.4d), new IntegerLiteral(5));
        rewritten = executor.rewrite(ceil, context);
        Assertions.assertEquals(new DoubleLiteral(3.4d), rewritten);

        Floor floor = new Floor(new DoubleLiteral(3.4d));
        rewritten = executor.rewrite(floor, context);
        Assertions.assertEquals(new DoubleLiteral(3d), rewritten);
        floor = new Floor(new DoubleLiteral(3.4d), new IntegerLiteral(5));
        rewritten = executor.rewrite(floor, context);
        Assertions.assertEquals(new DoubleLiteral(3.4d), rewritten);

        Exp exp = new Exp(new DoubleLiteral(0d));
        rewritten = executor.rewrite(exp, context);
        Assertions.assertEquals(new DoubleLiteral(1.0), rewritten);
        Expression exExp = new Exp(new DoubleLiteral(1000d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);

        Dexp dexp = new Dexp(new DoubleLiteral(0d));
        rewritten = executor.rewrite(dexp, context);
        Assertions.assertEquals(new DoubleLiteral(1.0), rewritten);
        dexp = new Dexp(new DoubleLiteral(1000d));
        rewritten = executor.rewrite(dexp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);

        Ln ln = new Ln(new DoubleLiteral(1d));
        rewritten = executor.rewrite(ln, context);
        Assertions.assertEquals(new DoubleLiteral(0.0), rewritten);
        exExp = new Ln(new DoubleLiteral(0.0d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        exExp = new Ln(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);

        exExp = new Ln(new DoubleLiteral(-1d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        exExp = new Ln(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Log(new DoubleLiteral(1.0d), new DoubleLiteral(1.0d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        exExp = new Log(new DoubleLiteral(10d), new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        exExp = new Log(new DoubleLiteral(2d), new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Log(new DoubleLiteral(Double.NaN), new DoubleLiteral(2d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Log2(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        exExp = new Log2(new DoubleLiteral(-1d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        exExp = new Log2(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Log10(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        exExp = new Log10(new DoubleLiteral(-1d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        exExp = new Log10(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Dlog10(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        exExp = new Dlog10(new DoubleLiteral(-1d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        exExp = new Dlog10(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Sqrt sqrt = new Sqrt(new DoubleLiteral(16d));
        rewritten = executor.rewrite(sqrt, context);
        Assertions.assertEquals(new DoubleLiteral(4d), rewritten);
        sqrt = new Sqrt(new DoubleLiteral(0d));
        rewritten = executor.rewrite(sqrt, context);
        Assertions.assertEquals(new DoubleLiteral(0d), rewritten);
        exExp = new Sqrt(new DoubleLiteral(-1d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        sqrt = new Sqrt(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(sqrt, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);

        Dsqrt dsqrt = new Dsqrt(new DoubleLiteral(16d));
        rewritten = executor.rewrite(dsqrt, context);
        Assertions.assertEquals(new DoubleLiteral(4d), rewritten);
        dsqrt = new Dsqrt(new DoubleLiteral(0d));
        rewritten = executor.rewrite(dsqrt, context);
        Assertions.assertEquals(new DoubleLiteral(0d), rewritten);
        dsqrt = new Dsqrt(new DoubleLiteral(-1d));
        rewritten = executor.rewrite(dsqrt, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        dsqrt = new Dsqrt(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(dsqrt, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);

        Power power = new Power(new DoubleLiteral(2d), new DoubleLiteral(3));
        rewritten = executor.rewrite(power, context);
        Assertions.assertEquals(new DoubleLiteral(8d), rewritten);
        exExp = new Power(new DoubleLiteral(2d), new DoubleLiteral(10000d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        exExp = new Power(new DoubleLiteral(-1d), new DoubleLiteral(1.1d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Power(new DoubleLiteral(1d), new DoubleLiteral(0d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(1d), rewritten);
        exExp = new Power(new DoubleLiteral(0d), new DoubleLiteral(1d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(0d), rewritten);
        exExp = new Power(new DoubleLiteral(1.1), new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(exExp, rewritten);
        exExp = new Power(new DoubleLiteral(-1d), new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(exExp, rewritten);
        exExp = new Power(new DoubleLiteral(-1d), new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Sin sin = new Sin(new DoubleLiteral(Math.PI / 2));
        rewritten = executor.rewrite(sin, context);
        Assertions.assertEquals(new DoubleLiteral(1d), rewritten);
        sin = new Sin(new DoubleLiteral(0d));
        rewritten = executor.rewrite(sin, context);
        Assertions.assertEquals(new DoubleLiteral(0d), rewritten);
        exExp = new Sin(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Sin(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Sin(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Sinh sinh = new Sinh(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(sinh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        sinh = new Sinh(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(sinh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        sinh = new Sinh(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(sinh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Cos cos = new Cos(new DoubleLiteral(0d));
        rewritten = executor.rewrite(cos, context);
        Assertions.assertEquals(new DoubleLiteral(1d), rewritten);
        exExp = new Cos(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Cos(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Tan tan = new Tan(new DoubleLiteral(0d));
        rewritten = executor.rewrite(tan, context);
        Assertions.assertEquals(new DoubleLiteral(0d), rewritten);
        exExp = new Tan(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Tan(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        exExp = new Cot(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Cot(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        exExp = new Sec(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Sec(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        exExp = new Csc(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        exExp = new Csc(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Asin asin = new Asin(new DoubleLiteral(1d));
        rewritten = executor.rewrite(asin, context);
        Assertions.assertEquals(new DoubleLiteral(Math.PI / 2), rewritten);
        exExp = new Asin(new DoubleLiteral(2d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);

        Acos acos = new Acos(new DoubleLiteral(1d));
        rewritten = executor.rewrite(acos, context);
        Assertions.assertEquals(new DoubleLiteral(0), rewritten);
        exExp = new Acos(new DoubleLiteral(2d));
        rewritten = executor.rewrite(exExp, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);

        Atan atan = new Atan(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(atan, context);
        Assertions.assertEquals(new DoubleLiteral(1.5707963267948966), rewritten);
        atan = new Atan(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(atan, context);
        Assertions.assertEquals(new DoubleLiteral(-1.5707963267948966), rewritten);
        atan = new Atan(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(atan, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Asinh asinh = new Asinh(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(asinh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        asinh = new Asinh(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(asinh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        asinh = new Asinh(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(asinh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Acosh acosh = new Acosh(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(acosh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        acosh = new Acosh(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(acosh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        acosh = new Acosh(new DoubleLiteral(0));
        rewritten = executor.rewrite(acosh, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);

        Atanh atanh = new Atanh(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(atanh, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        atanh = new Atanh(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(atanh, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);
        atanh = new Atanh(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(atanh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Even even = new Even(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(even, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        even = new Even(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(even, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        even = new Even(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(even, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Cbrt cbrt = new Cbrt(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(cbrt, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        cbrt = new Cbrt(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(cbrt, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        cbrt = new Cbrt(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(cbrt, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Cosh cosh = new Cosh(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(cosh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        cosh = new Cosh(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(cosh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        cosh = new Cosh(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(cosh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Tanh tanh = new Tanh(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(tanh, context);
        Assertions.assertEquals(new DoubleLiteral(1d), rewritten);
        tanh = new Tanh(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(tanh, context);
        Assertions.assertEquals(new DoubleLiteral(-1d), rewritten);
        tanh = new Tanh(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(tanh, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Sign sign = new Sign(new DoubleLiteral(1d));
        rewritten = executor.rewrite(sign, context);
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), rewritten);
        sign = new Sign(new DoubleLiteral(-1d));
        rewritten = executor.rewrite(sign, context);
        Assertions.assertEquals(new TinyIntLiteral((byte) -1), rewritten);
        sign = new Sign(new DoubleLiteral(0d));
        rewritten = executor.rewrite(sign, context);
        Assertions.assertEquals(new TinyIntLiteral((byte) 0), rewritten);

        Bin bin = new Bin(new BigIntLiteral(5));
        rewritten = executor.rewrite(bin, context);
        Assertions.assertEquals(new VarcharLiteral("101"), rewritten);

        BitCount bitCount = new BitCount(new BigIntLiteral(16));
        rewritten = executor.rewrite(bitCount, context);
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), rewritten);
        bitCount = new BitCount(new BigIntLiteral(-1));
        rewritten = executor.rewrite(bitCount, context);
        Assertions.assertEquals(new TinyIntLiteral((byte) 64), rewritten);

        Add add = new Add(new DoubleLiteral(Double.POSITIVE_INFINITY), new DoubleLiteral(100));
        rewritten = executor.rewrite(add, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        add = new Add(new DoubleLiteral(Double.POSITIVE_INFINITY), new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(add, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        add = new Add(new DoubleLiteral(Double.NEGATIVE_INFINITY), new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(add, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        add = new Add(new DoubleLiteral(Double.NaN), new DoubleLiteral(1));
        rewritten = executor.rewrite(add, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Subtract subtract = new Subtract(new DoubleLiteral(Double.POSITIVE_INFINITY), new DoubleLiteral(100));
        rewritten = executor.rewrite(subtract, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        subtract = new Subtract(new DoubleLiteral(1), new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(subtract, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        subtract = new Subtract(new DoubleLiteral(Double.POSITIVE_INFINITY), new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(subtract, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Multiply multiply = new Multiply(new DoubleLiteral(1e300), new DoubleLiteral(1e100));
        rewritten = executor.rewrite(multiply, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        multiply = new Multiply(new DoubleLiteral(-1e300), new DoubleLiteral(1e100));
        rewritten = executor.rewrite(multiply, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        multiply = new Multiply(new DoubleLiteral(Double.POSITIVE_INFINITY), new DoubleLiteral(100));
        rewritten = executor.rewrite(multiply, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        multiply = new Multiply(new DoubleLiteral(Double.POSITIVE_INFINITY), new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(multiply, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);

        Divide divide = new Divide(new DoubleLiteral(Double.POSITIVE_INFINITY), new DoubleLiteral(1e100));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        divide = new Divide(new DoubleLiteral(Double.NEGATIVE_INFINITY), new DoubleLiteral(1e100));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        divide = new Divide(new DoubleLiteral(Double.NEGATIVE_INFINITY), new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        // DECIMALV2 division is NULL only for a zero divisor, as BE executes it
        DecimalV2Type decimalV2 = DecimalV2Type.SYSTEM_DEFAULT;
        divide = new Divide(new DecimalLiteral(new BigDecimal("0")), new DecimalLiteral(new BigDecimal("2")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalLiteral(decimalV2, new BigDecimal("0")), rewritten);
        divide = new Divide(new DecimalLiteral(new BigDecimal("1")), new DecimalLiteral(new BigDecimal("0")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new NullLiteral(decimalV2), rewritten);
        // a DECIMALV2 quotient keeps scale 9 and rounds like BE DecimalV2Value::operator/
        divide = new Divide(new DecimalLiteral(decimalV2, new BigDecimal("1")),
                new DecimalLiteral(decimalV2, new BigDecimal("3")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalLiteral(decimalV2, new BigDecimal("0.333333333")), rewritten);
        divide = new Divide(new DecimalLiteral(decimalV2, new BigDecimal("1")),
                new DecimalLiteral(decimalV2, new BigDecimal("1024")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalLiteral(decimalV2, new BigDecimal("0.000976563")), rewritten);
        divide = new Divide(new DecimalLiteral(decimalV2, new BigDecimal("-2")),
                new DecimalLiteral(decimalV2, new BigDecimal("3")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalLiteral(decimalV2, new BigDecimal("-0.666666667")), rewritten);
        // BE rounds up once the remainder reaches divisor >> 1, which differs from half up for an odd divisor
        divide = new Divide(new DecimalLiteral(decimalV2, new BigDecimal("1")),
                new DecimalLiteral(decimalV2, new BigDecimal("0.000000003")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalLiteral(decimalV2, new BigDecimal("333333333.333333334")), rewritten);
        divide = new Divide(new DecimalLiteral(decimalV2, new BigDecimal("1")),
                new DecimalLiteral(decimalV2, new BigDecimal("0.000000001")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalLiteral(decimalV2, new BigDecimal("1000000000")), rewritten);

        // a DECIMALV3 quotient is truncated toward zero at the result scale like BE DivideDecimalImpl;
        // type coercion casts 2.0 / 3 to DECIMALV3(6, 5) / DECIMALV3(3, 0) with result DECIMALV3(6, 5)
        DecimalV3Type dividendType = DecimalV3Type.createDecimalV3Type(6, 5);
        DecimalV3Type divisorType = DecimalV3Type.createDecimalV3Type(3, 0);
        DecimalV3Type quotientType = DecimalV3Type.createDecimalV3Type(6, 5);
        divide = new Divide(new DecimalV3Literal(dividendType, new BigDecimal("2.00000")),
                new DecimalV3Literal(divisorType, new BigDecimal("3")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalV3Literal(quotientType, new BigDecimal("0.66666")), rewritten);
        divide = new Divide(new DecimalV3Literal(dividendType, new BigDecimal("-2.00000")),
                new DecimalV3Literal(divisorType, new BigDecimal("3")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalV3Literal(quotientType, new BigDecimal("-0.66666")), rewritten);
        divide = new Divide(new DecimalV3Literal(dividendType, new BigDecimal("1.00000")),
                new DecimalV3Literal(DecimalV3Type.createDecimalV3Type(4, 0), new BigDecimal("1024")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new DecimalV3Literal(quotientType, new BigDecimal("0.00097")), rewritten);
        divide = new Divide(new DecimalV3Literal(dividendType, new BigDecimal("1.00000")),
                new DecimalV3Literal(divisorType, new BigDecimal("0")));
        rewritten = executor.rewrite(divide, context);
        Assertions.assertEquals(new NullLiteral(quotientType), rewritten);

        Fmod fmod = new Fmod(new DoubleLiteral(Double.POSITIVE_INFINITY), new DoubleLiteral(1));
        rewritten = executor.rewrite(fmod, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        fmod = new Fmod(new DoubleLiteral(Double.NEGATIVE_INFINITY), new DoubleLiteral(1));
        rewritten = executor.rewrite(fmod, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        fmod = new Fmod(new DoubleLiteral(Double.NaN), new DoubleLiteral(1));
        rewritten = executor.rewrite(fmod, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
        fmod = new Fmod(new DoubleLiteral(Double.NaN), new DoubleLiteral(0));
        rewritten = executor.rewrite(fmod, context);
        Assertions.assertEquals(new NullLiteral(DoubleType.INSTANCE), rewritten);

        fmod = new Fmod(new FloatLiteral(Float.POSITIVE_INFINITY), new FloatLiteral(1));
        rewritten = executor.rewrite(fmod, context);
        Assertions.assertEquals(new FloatLiteral(Float.NaN), rewritten);
        fmod = new Fmod(new FloatLiteral(Float.NEGATIVE_INFINITY), new FloatLiteral(1));
        rewritten = executor.rewrite(fmod, context);
        Assertions.assertEquals(new FloatLiteral(Float.NaN), rewritten);
        fmod = new Fmod(new FloatLiteral(Float.NaN), new FloatLiteral(1));
        rewritten = executor.rewrite(fmod, context);
        Assertions.assertEquals(new FloatLiteral(Float.NaN), rewritten);
        fmod = new Fmod(new FloatLiteral(Float.NaN), new FloatLiteral(0));
        rewritten = executor.rewrite(fmod, context);
        Assertions.assertEquals(new NullLiteral(FloatType.INSTANCE), rewritten);

        Radians radians = new Radians(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(radians, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        radians = new Radians(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(radians, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        radians = new Radians(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(radians, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);

        Degrees degrees = new Degrees(new DoubleLiteral(Double.POSITIVE_INFINITY));
        rewritten = executor.rewrite(degrees, context);
        Assertions.assertEquals(new DoubleLiteral(Double.POSITIVE_INFINITY), rewritten);
        degrees = new Degrees(new DoubleLiteral(Double.NEGATIVE_INFINITY));
        rewritten = executor.rewrite(degrees, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NEGATIVE_INFINITY), rewritten);
        degrees = new Degrees(new DoubleLiteral(Double.NaN));
        rewritten = executor.rewrite(degrees, context);
        Assertions.assertEquals(new DoubleLiteral(Double.NaN), rewritten);
    }

    @Test
    void testCompareFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        assertRewriteAfterTypeCoercion("'1' = 2", "false");
        assertRewriteAfterTypeCoercion("1 = 2", "false");
        assertRewriteAfterTypeCoercion("1 != 2", "true");
        assertRewriteAfterTypeCoercion("2 > 2", "false");
        assertRewriteAfterTypeCoercion("3 * 10 + 1 / 2 >= 2", "true");
        assertRewriteAfterTypeCoercion("3 < 2", "false");
        assertRewriteAfterTypeCoercion("3 <= 2", "false");
        assertRewriteAfterTypeCoercion("3 <= null", "null");
        assertRewriteAfterTypeCoercion("3 >= null", "null");
        assertRewriteAfterTypeCoercion("null <=> null", "true");
        assertRewriteAfterTypeCoercion("2 <=> null", "false");
        assertRewriteAfterTypeCoercion("2 <=> 2", "true");
    }

    @Test
    void testArithmeticFold() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(FoldConstantRuleOnFE.VISITOR_INSTANCE)
        ));
        assertRewrite("1 + 1", Literal.of((short) 2));
        assertRewrite("1 - 1", Literal.of((short) 0));
        assertRewrite("100 + 100", Literal.of((short) 200));
        assertRewrite("1 - 2", Literal.of((short) -1));
        assertRewriteAfterTypeCoercion("1 - 2 > 1", "false");
        assertRewriteAfterTypeCoercion("1 - 2 + 1 > 1 + 1 - 100", "true");
        assertRewriteAfterTypeCoercion("10 * 2 / 1 + 1 > (1 + 1) - 100", "true");

        // a + 1 > 2
        Slot a = SlotReference.of("a", IntegerType.INSTANCE);

        // a > (1 + 10) / 2 * (10 + 1)
        Expression e3 = PARSER.parseExpression("(1 + 10) / 2 * (10 + 1)");
        Expression e4 = new GreaterThan(a, e3);
        Expression e5 = new GreaterThan(new Cast(a, DoubleType.INSTANCE), Literal.of(60.5D));
        assertRewrite(e4, e5);

        // a > 1
        Expression e6 = new GreaterThan(a, Literal.of(1));
        assertRewrite(e6, e6);
        assertRewrite(a, a);

        // a
        assertRewrite(a, a);

        // 1
        Literal one = Literal.of(1);
        assertRewrite(one, one);
    }

    @Test
    void testDateV2TypeDateTimeArithmeticFunctions() {
        DateV2Literal dateLiteral = new DateV2Literal("1999-12-31");
        IntegerLiteral integerLiteral = new IntegerLiteral(30);

        String[] answer = {
                "'2000-01-30'", "'1999-12-01'", "'2029-12-31'", "'1969-12-31'",
                "'2002-06-30'", "'1997-06-30'", "'2000-01-30'", "'1999-12-01'",
                "1999", "4", "12", "6", "31", "365", "31",
                "'1999-12-27'", "'1999-12-31'"
        };
        int answerIdx = 0;

        Assertions.assertEquals(DateTimeArithmetic.dateAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.dateSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.yearsAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.yearsSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.monthsAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.monthsSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.daysAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.daysSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);

        Assertions.assertEquals(DateTimeExtractAndTransform.year(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.quarter(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.month(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.dayOfWeek(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.dayOfMonth(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.dayOfYear(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.day(dateLiteral).toSql(), answer[answerIdx++]);

        Assertions.assertEquals(DateTimeExtractAndTransform.toMonday(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.lastDay(dateLiteral).toSql(), answer[answerIdx]);
    }

    @Test
    void testDateError() {
        boolean isError = false;
        try {
            new DateV2Literal("0000-02-29");
        } catch (AnalysisException e) {
            Assertions.assertEquals(e.getMessage(), "date/datetime literal [0000-02-29] is out of range");
            isError = true;
        }
        Assertions.assertEquals(isError, true);
    }

    // Expected values follow BE is_leap (`&& year` in be/src/util/time_lut.h) and the
    // FE parser rule that February 29 is valid only when year > 0 (DateLiteral.checkDate).
    // Issue 68723: Java LocalDateTime treats year 0 as leap, so unfixed folding yields
    // 0000-02-29 for date_add('0000-02-28', 1) and last_day('0000-02-01').
    // Edge years 4, 100, 400, 1900, 2000 match the proleptic Gregorian rule; only year 0
    // differs, because 0 is divisible by 400 but BE requires a non-zero year.
    @Test
    void testYear0IsCommonYearInFolding() {
        DateV2Literal year0Feb28 = new DateV2Literal("0000-02-28");
        DateV2Literal year0Mar1 = new DateV2Literal("0000-03-01");
        DateV2Literal year0Feb1 = new DateV2Literal("0000-02-01");
        DateTimeV2Literal year0Feb28Ts = new DateTimeV2Literal(
                DateTimeV2Type.SYSTEM_DEFAULT, "0000-02-28 12:34:56");
        DateTimeV2Literal year0Feb1Ts = new DateTimeV2Literal(
                DateTimeV2Type.SYSTEM_DEFAULT, "0000-02-01 12:34:56");
        IntegerLiteral one = new IntegerLiteral(1);
        IntegerLiteral two = new IntegerLiteral(2);
        IntegerLiteral four = new IntegerLiteral(4);

        Assertions.assertEquals("'0000-03-01'", DateTimeArithmetic.dateAdd(year0Feb28, one).toSql());
        Assertions.assertEquals("'0000-03-02'", DateTimeArithmetic.dateAdd(year0Feb28, two).toSql());
        Assertions.assertEquals("'0000-02-28'", DateTimeArithmetic.dateSub(year0Mar1, one).toSql());
        Assertions.assertEquals("'0000-02-27'", DateTimeArithmetic.dateSub(year0Mar1, two).toSql());
        Assertions.assertEquals("'0000-03-01 12:34:56'",
                DateTimeArithmetic.dateAdd(year0Feb28Ts, one).toSql());
        Assertions.assertEquals("'0000-02-28'", DateTimeExtractAndTransform.lastDay(year0Feb1).toSql());
        Assertions.assertEquals("'0000-02-28'", DateTimeExtractAndTransform.lastDay(year0Feb1Ts).toSql());

        // daynr(0000-03-01) - daynr(0000-01-01) + 1 = 60, matching BE/MySQL TO_DAYS.
        Assertions.assertEquals("59", DateTimeExtractAndTransform.dayOfYear(year0Feb28).toSql());
        Assertions.assertEquals("60", DateTimeExtractAndTransform.dayOfYear(year0Mar1).toSql());
        Assertions.assertEquals("61",
                DateTimeExtractAndTransform.dayOfYear(new DateV2Literal("0000-03-02")).toSql());
        Assertions.assertEquals("62",
                DateTimeExtractAndTransform.dayOfYear(new DateV2Literal("0000-03-03")).toSql());
        Assertions.assertEquals("365",
                DateTimeExtractAndTransform.dayOfYear(new DateV2Literal("0000-12-31")).toSql());

        // weekday = (ISO Monday=1..Sunday=7 + 6) % 7. 0000-03-01 is Wednesday in both
        // calendars; 0000-02-28 is the previous day in the Doris calendar (Tuesday = 1).
        Assertions.assertEquals("1", DateTimeExtractAndTransform.weekDay(year0Feb28).toSql());
        Assertions.assertEquals("2", DateTimeExtractAndTransform.weekDay(year0Mar1).toSql());

        // DateV2Value::calc_week returns 0 for every date in year 0.
        for (int mode = 0; mode <= 7; mode++) {
            IntegerLiteral modeLiteral = new IntegerLiteral(mode);
            Assertions.assertEquals("0", DateTimeExtractAndTransform.week(year0Feb28, modeLiteral).toSql());
            Assertions.assertEquals("0", DateTimeExtractAndTransform.week(year0Mar1, modeLiteral).toSql());
            Assertions.assertEquals("0",
                    DateTimeExtractAndTransform.week(new DateV2Literal("0000-12-31"), modeLiteral).toSql());
        }

        Assertions.assertEquals("'0000-02-28'",
                DateTimeArithmetic.monthsAdd(new DateV2Literal("0000-01-31"), one).toSql());
        Assertions.assertEquals("'0000-02-28'",
                DateTimeArithmetic.yearsSub(new DateV2Literal("0004-02-29"), four).toSql());

        Assertions.assertEquals("'0004-02-29'",
                DateTimeArithmetic.dateAdd(new DateV2Literal("0004-02-28"), one).toSql());
        Assertions.assertEquals("'0004-02-29'",
                DateTimeExtractAndTransform.lastDay(new DateV2Literal("0004-02-01")).toSql());
        Assertions.assertEquals("'0100-03-01'",
                DateTimeArithmetic.dateAdd(new DateV2Literal("0100-02-28"), one).toSql());
        Assertions.assertEquals("'0400-02-29'",
                DateTimeArithmetic.dateAdd(new DateV2Literal("0400-02-28"), one).toSql());
        Assertions.assertEquals("'1900-03-01'",
                DateTimeArithmetic.dateAdd(new DateV2Literal("1900-02-28"), one).toSql());
        Assertions.assertEquals("'2000-02-29'",
                DateTimeArithmetic.dateAdd(new DateV2Literal("2000-02-28"), one).toSql());
    }

    // BE calc_daynr / is_leap: year 0 has 365 days, so day-of-year 59 is 0000-02-28
    // and day-of-year 60 is 0000-03-01 (issue 68723). Java plusDays from 0000-01-01
    // treats year 0 as leap and yields 0000-02-29 for makedate(0, 60).
    @Test
    void testYear0MakeDate() {
        Assertions.assertEquals("'0000-02-28'",
                DateTimeExtractAndTransform.makeDate(new IntegerLiteral(0),
                        new IntegerLiteral(59)).toSql());
        Assertions.assertEquals("'0000-03-01'",
                DateTimeExtractAndTransform.makeDate(new IntegerLiteral(0),
                        new IntegerLiteral(60)).toSql());
    }

    // 0000-02-25 + 7 days: Doris (365-day year 0 via BE is_leap) lands on 0000-03-04.
    // Java inserts 0000-02-29 and lands on 0000-03-03.
    @Test
    void testYear0WeeksAdd() {
        Assertions.assertEquals("'0000-03-04'",
                DateTimeArithmetic.weeksAdd(new DateV2Literal("0000-02-25"),
                        new IntegerLiteral(1)).toSql());
        Assertions.assertEquals("'0000-02-25'",
                DateTimeArithmetic.weeksSub(new DateV2Literal("0000-03-04"),
                        new IntegerLiteral(1)).toSql());
    }

    // TIMESTAMPTZ day arithmetic uses the session-local civil calendar, as BE
    // TimestampTzValue::date_add_days does with cctz, so year 0 keeps February 29
    // there. Landing on UTC 0000-02-29 is rejected in both FE and BE.
    @Test
    void testYear0TimestampTzDateAdd() {
        TimestampTzLiteral start = new TimestampTzLiteral("0000-02-28 12:34:56+00:00");
        Assertions.assertEquals("'0000-03-01 12:34:56+00:00'",
                DateTimeArithmetic.dateAdd(start, new IntegerLiteral(2)).toSql());
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeArithmetic.dateAdd(start, new IntegerLiteral(1)));
    }

    // BE TIMESTAMPTZ months_add/months_sub and weeks_add/weeks_sub still operate on
    // UTC DateV2Value, so year 0 clamps February 29 to February 28 and skips 0000-02-29.
    @Test
    void testYear0TimestampTzMonthsAndWeeks() {
        IntegerLiteral one = new IntegerLiteral(1);
        Assertions.assertEquals("'0000-02-28 12:34:56+00:00'",
                DateTimeArithmetic.monthsAdd(
                        new TimestampTzLiteral("0000-01-31 12:34:56+00:00"), one).toSql());
        Assertions.assertEquals("'0000-02-28 12:34:56+00:00'",
                DateTimeArithmetic.monthsSub(
                        new TimestampTzLiteral("0000-03-31 12:34:56+00:00"), one).toSql());
        Assertions.assertEquals("'0000-03-04 12:34:56+00:00'",
                DateTimeArithmetic.weeksAdd(
                        new TimestampTzLiteral("0000-02-25 12:34:56+00:00"), one).toSql());
        Assertions.assertEquals("'0000-02-25 12:34:56+00:00'",
                DateTimeArithmetic.weeksSub(
                        new TimestampTzLiteral("0000-03-04 12:34:56+00:00"), one).toSql());
    }

    @Test
    void testDateTimeV2TypeDateTimeArithmeticFunctions() {
        DateTimeV2Literal dateLiteral = new DateTimeV2Literal(DateTimeV2Type.SYSTEM_DEFAULT, "1999-12-31 23:59:59");
        IntegerLiteral integerLiteral = new IntegerLiteral(30);
        BigIntLiteral bigIntLiteral = new BigIntLiteral(30);
        VarcharLiteral format = new VarcharLiteral("%Y-%m-%d");

        String[] answer = {
                "'2000-01-30 23:59:59'", "'1999-12-01 23:59:59'", "'2029-12-31 23:59:59'",
                "'1969-12-31 23:59:59'",
                "'2002-06-30 23:59:59'", "'1997-06-30 23:59:59'", "'2000-01-30 23:59:59'",
                "'1999-12-01 23:59:59'",
                "'2000-01-02 05:59:59'", "'1999-12-30 17:59:59'", "'2000-01-01 00:29:59'",
                "'1999-12-31 23:29:59'", "'2000-01-01 00:00:29'", "'1999-12-31 23:59:29'",
                "'1999-12-31 23:59:59.000030'", "'1999-12-31 23:59:58.999970'", "'1999-12-31 23:59:59.030000'",
                "'1999-12-31 23:59:58.970000'",
                "1999", "4", "12", "6", "31", "365", "31", "23", "59", "59",
                "'1999-12-31'", "'1999-12-27'", "'1999-12-31'", "'1999-12-31'", "730484", "'1999-12-31'",
                "'1999-12-31'"
        };
        int answerIdx = 0;

        Assertions.assertEquals(DateTimeArithmetic.dateAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.dateSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.yearsAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.yearsSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.monthsAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.monthsSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.daysAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.daysSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.hoursAdd(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.hoursSub(dateLiteral, integerLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.minutesAdd(dateLiteral, bigIntLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.minutesSub(dateLiteral, bigIntLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.secondsAdd(dateLiteral, bigIntLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.secondsSub(dateLiteral, bigIntLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.microSecondsAdd(dateLiteral, bigIntLiteral).toSql(),
                        answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.microSecondsSub(dateLiteral, bigIntLiteral).toSql(),
                        answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.milliSecondsAdd(dateLiteral, bigIntLiteral).toSql(),
                        answer[answerIdx++]);
        Assertions.assertEquals(DateTimeArithmetic.milliSecondsSub(dateLiteral, bigIntLiteral).toSql(),
                        answer[answerIdx++]);

        Assertions.assertEquals(DateTimeExtractAndTransform.year(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.quarter(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.month(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.dayOfWeek(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.dayOfMonth(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.dayOfYear(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.day(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.hour(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.minute(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.second(dateLiteral).toSql(), answer[answerIdx++]);

        Assertions.assertEquals(DateTimeExtractAndTransform.dateFormat(dateLiteral, format).toSql(),
                answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.toMonday(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.lastDay(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.toDate(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.toDays(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.date(dateLiteral).toSql(), answer[answerIdx++]);
        Assertions.assertEquals(DateTimeExtractAndTransform.dateV2(dateLiteral).toSql(), answer[answerIdx]);

        Assertions.assertEquals("'2021 52 2021 52'", DateTimeExtractAndTransform.dateFormat(
                        new DateTimeV2Literal("2022-01-01 00:12:42"),
                        new VarcharLiteral("%x %v %X %V")).toSql());
        Assertions.assertEquals("'2023 18 2023 19'", DateTimeExtractAndTransform.dateFormat(
                        new DateTimeV2Literal("2023-05-07 02:41:42"),
                        new VarcharLiteral("%x %v %X %V")).toSql());

        Assertions.assertTrue(new DateTimeV2Literal("2021-01-01 12:12:14.000000").compareTo((ComparableLiteral) TimeRoundSeries
                .secondCeil(new DateTimeV2Literal("2021-01-01 12:12:12.123"), new IntegerLiteral(2))) == 0);
        Assertions.assertTrue(new DateTimeV2Literal("2021-01-01 12:12:12.000000").compareTo((ComparableLiteral) TimeRoundSeries
                .secondFloor(new DateTimeV2Literal("2021-01-01 12:12:12.123"), new IntegerLiteral(2))) == 0);

    }

    @Test
    void testTimeStampNsDateTimeFunctions() {
        TimeStampNsLiteral beforeEpoch = new TimeStampNsLiteral("1969-12-31 23:59:59.999999999");
        TimeStampNsLiteral epoch = new TimeStampNsLiteral("1970-01-01 00:00:00.000000000");
        TimeStampNsLiteral normal = new TimeStampNsLiteral("2024-02-29 12:34:56.123456789");

        Assertions.assertEquals("'1970-01-01 00:00:00.999999999'",
                DateTimeArithmetic.secondsAdd(beforeEpoch, new BigIntLiteral(1)).toSql());
        Assertions.assertEquals("'1970-01-01 00:00:00.000000999'",
                DateTimeArithmetic.microSecondsAdd(beforeEpoch, new BigIntLiteral(1)).toSql());
        Assertions.assertEquals("'1970-01-01 00:00:00.000000000'",
                DateTimeArithmetic.nanoSecondsAdd(beforeEpoch, new BigIntLiteral(1)).toSql());
        Assertions.assertEquals("'1969-12-31 23:59:59.999999999'",
                DateTimeArithmetic.nanoSecondsSub(epoch, new BigIntLiteral(1)).toSql());
        Assertions.assertEquals("'1970-01-01 00:00:00.000000000'",
                DateTimeArithmetic.nanoSecondsSub(
                        TimeStampNsLiteral.getMinValue(), new BigIntLiteral(Long.MIN_VALUE)).toSql());
        Assertions.assertEquals("'2024-03-01 12:34:56.123456789'",
                DateTimeArithmetic.daysAdd(normal, new IntegerLiteral(1)).toSql());
        Assertions.assertEquals("2024", DateTimeExtractAndTransform.year(normal).toSql());
        Assertions.assertEquals("123456", DateTimeExtractAndTransform.microsecond(normal).toSql());
        Assertions.assertEquals("123456789", DateTimeExtractAndTransform.nanosecond(normal).toSql());
        Assertions.assertEquals("'2024-02-29 12:34:56.123456'", DateTimeExtractAndTransform
                .dateFormat(normal, new VarcharLiteral("%Y-%m-%d %H:%i:%s.%f")).toSql());
        Assertions.assertEquals("'2024-02-29 12:34:56.000000000'", DateTimeExtractAndTransform
                .dateTrunc(normal, new VarcharLiteral("second")).toSql());

        Assertions.assertEquals("1", DateTimeExtractAndTransform.microsecondsDiff(
                new TimeStampNsLiteral("1970-01-01 00:00:00.000001999"), epoch).toSql());
        Assertions.assertEquals("2", DateTimeExtractAndTransform.nanosecondsDiff(
                new TimeStampNsLiteral("1970-01-01 00:00:00.000000001"), beforeEpoch).toSql());
        Assertions.assertEquals(Long.toString(Long.MAX_VALUE), DateTimeExtractAndTransform.nanosecondsDiff(
                TimeStampNsLiteral.getMaxValue(), epoch).toSql());
        Assertions.assertEquals(Long.toString(Long.MIN_VALUE), DateTimeExtractAndTransform.nanosecondsDiff(
                TimeStampNsLiteral.getMinValue(), epoch).toSql());
        Assertions.assertEquals("-1", DateTimeExtractAndTransform.microsecondsDiff(
                epoch, new TimeStampNsLiteral("1970-01-01 00:00:00.000001999")).toSql());
        Assertions.assertEquals("1", DateTimeExtractAndTransform.secondsDiff(
                new TimeStampNsLiteral("1970-01-01 00:00:01.999999999"), epoch).toSql());

        TimeStampNsLiteral roundValue = new TimeStampNsLiteral("1970-01-01 00:00:02.123456789");
        TimeStampNsLiteral roundOrigin = new TimeStampNsLiteral("1970-01-01 00:00:00.500000000");
        Assertions.assertEquals("'1970-01-01 00:00:01.500000000'",
                TimeRoundSeries.secondFloorTimeStampNs(roundValue, roundOrigin).toSql());
        Assertions.assertEquals("'1970-01-01 00:00:02.500000000'",
                TimeRoundSeries.secondCeilTimeStampNs(roundValue, roundOrigin).toSql());
        TimeStampNsLiteral nanosecondRoundValue = new TimeStampNsLiteral("1970-01-01 00:00:02.000000006");
        TimeStampNsLiteral nanosecondRoundOrigin = new TimeStampNsLiteral("1970-01-01 00:00:00.000000005");
        Assertions.assertEquals("'1970-01-01 00:00:02.000000005'",
                TimeRoundSeries.secondFloorTimeStampNs(nanosecondRoundValue, nanosecondRoundOrigin).toSql());
        Assertions.assertEquals("'1970-01-01 00:00:03.000000005'",
                TimeRoundSeries.secondCeilTimeStampNs(nanosecondRoundValue, nanosecondRoundOrigin).toSql());
        Assertions.assertEquals("'2024-01-01 00:00:00.000000000'",
                TimeRoundSeries.yearFloorTimeStampNs(normal).toSql());
        Assertions.assertEquals("'2025-01-01 00:00:00.000000000'",
                TimeRoundSeries.yearCeilTimeStampNs(normal).toSql());
        Assertions.assertEquals("'2024-04-01 00:00:00.000000000'",
                TimeRoundSeries.quarterCeilTimeStampNs(normal).toSql());
        TimeStampNsLiteral quarterOrigin = new TimeStampNsLiteral("2024-03-01 00:00:00.000000001");
        TimeStampNsLiteral valueAfterQuarterOrigin =
                new TimeStampNsLiteral("2024-04-01 00:00:00.000000002");
        Assertions.assertEquals("'2024-03-01 00:00:00.000000001'",
                TimeRoundSeries.quarterFloorTimeStampNs(valueAfterQuarterOrigin, quarterOrigin).toSql());
        Assertions.assertEquals("'2024-06-01 00:00:00.000000001'",
                TimeRoundSeries.quarterCeilTimeStampNs(valueAfterQuarterOrigin, quarterOrigin).toSql());
        Assertions.assertEquals("'2024-03-01 00:00:00.000000000'",
                TimeRoundSeries.monthCeilTimeStampNs(normal).toSql());
        Assertions.assertEquals("'2024-03-01 00:00:00.000000000'",
                TimeRoundSeries.dayCeilTimeStampNs(normal).toSql());
        Assertions.assertEquals("'2024-02-29 13:00:00.000000000'",
                TimeRoundSeries.hourCeilTimeStampNs(normal).toSql());
        Assertions.assertEquals("'2024-02-29 12:35:00.000000000'",
                TimeRoundSeries.minuteCeilTimeStampNs(normal).toSql());

        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeArithmetic.nanoSecondsSub(
                        TimeStampNsLiteral.getMinValue(), new BigIntLiteral(1)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeArithmetic.nanoSecondsAdd(
                        TimeStampNsLiteral.getMaxValue(), new BigIntLiteral(1)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.nanosecondsDiff(
                        TimeStampNsLiteral.getMaxValue(), TimeStampNsLiteral.getMinValue()));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeArithmetic.microSecondsSub(TimeStampNsLiteral.getMinValue(), new BigIntLiteral(1)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeArithmetic.secondsAdd(TimeStampNsLiteral.getMaxValue(), new BigIntLiteral(1)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeArithmetic.secondMicrosecondAdd(
                        epoch, new VarcharLiteral("18446744073709551620.000000")));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeArithmetic.secondMicrosecondSub(
                        epoch, new VarcharLiteral("18446744073709551620.000000")));
        Assertions.assertThrows(AnalysisException.class,
                () -> TimeRoundSeries.secondFloorTimeStampNs(TimeStampNsLiteral.getMinValue()));
    }

    @Test
    void testDateDiff() {
        DateV2Literal dateV2Literal = new DateV2Literal("2001-12-31");
        DateTimeV2Literal dateTimeV2Literal = new DateTimeV2Literal("2001-12-31 00:00:01");

        DateV2Literal dateV2Literal1 = new DateV2Literal("2006-12-31");
        DateTimeV2Literal dateTimeV2Literal1 = new DateTimeV2Literal("2006-12-31 01:00:01");
        TimeStampNsLiteral timeStampNsLiteral = new TimeStampNsLiteral("2001-12-31 23:59:59.999999999");
        TimeStampNsLiteral timeStampNsLiteral1 = new TimeStampNsLiteral("2006-12-31 00:00:00.000000000");

        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateV2Literal, dateV2Literal1).toSql(), "-1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateV2Literal1, dateV2Literal).toSql(), "1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateV2Literal, dateTimeV2Literal1).toSql(), "-1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateTimeV2Literal1, dateV2Literal).toSql(), "1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateTimeV2Literal, dateV2Literal1).toSql(), "-1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateV2Literal1, dateTimeV2Literal).toSql(), "1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateTimeV2Literal, dateTimeV2Literal1).toSql(), "-1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateTimeV2Literal1, dateTimeV2Literal).toSql(), "1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(timeStampNsLiteral, timeStampNsLiteral1).toSql(), "-1826");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(timeStampNsLiteral1, timeStampNsLiteral).toSql(), "1826");

        DateV2Literal zeroDateV2Literal = new DateV2Literal("0000-01-01");
        DateTimeV2Literal zeroDateTimeV2Literal = new DateTimeV2Literal("0000-01-01 00:00:00");
        DateTimeV2Literal dateTimeV2Literal2 = new DateTimeV2Literal("2021-12-31 12:23:34");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateTimeV2Literal2, zeroDateV2Literal).toSql(), "738519");
        Assertions.assertEquals(DateTimeArithmetic.dateDiff(dateTimeV2Literal2, zeroDateTimeV2Literal).toSql(), "738519");
    }

    @Test
    void testDateTrunc() {
        DateTimeV2Literal dateTimeV2Literal = new DateTimeV2Literal("2001-12-31 01:01:01");

        String[] tags = {"year", "month", "day", "hour", "minute", "second"};

        String[] answer = {
                "'2001-01-01 00:00:00'", "'2001-12-01 00:00:00'", "'2001-12-31 00:00:00'",
                "'2001-12-31 01:00:00'", "'2001-12-31 01:01:00'", "'2001-12-31 01:01:01'"
        };
        int answerIdx = 0;

        for (String tag : tags) {
            Assertions.assertEquals(DateTimeExtractAndTransform.dateTrunc(dateTimeV2Literal, new VarcharLiteral(tag)).toSql(),
                    answer[answerIdx++]);
        }
    }

    @Test
    void testDateConstructFunction() {
        String[] answer = {
                "'2001-07-19'", "'6411-08-17'", "'0000-01-01'", "'1977-06-03 17:57:24'",
                "'1977-06-03'", "1008909293", "1008864000.000000"
        };
        int answerIdx = 0;

        Assertions.assertEquals(answer[answerIdx++], DateTimeExtractAndTransform.makeDate(
                new IntegerLiteral(2001),
                new IntegerLiteral(200)
        ).toSql());
        Assertions.assertEquals(answer[answerIdx++], DateTimeExtractAndTransform.fromDays(
                new IntegerLiteral(2341798)
        ).toSql());
        Assertions.assertEquals(answer[answerIdx++], DateTimeExtractAndTransform.fromDays(
                new IntegerLiteral(1)
        ).toSql());
        Assertions.assertEquals(answer[answerIdx++], DateTimeExtractAndTransform.fromUnixTime(
                new BigIntLiteral(234179844)
        ).toSql());
        Assertions.assertEquals(answer[answerIdx++], DateTimeExtractAndTransform.fromUnixTime(
                new BigIntLiteral(234179844),
                new VarcharLiteral("%Y-%m-%d")
        ).toSql());
        Assertions.assertEquals(answer[answerIdx++], DateTimeExtractAndTransform.unixTimestamp(
                        new DateTimeV2Literal("2001-12-21 12:34:53")
        ).toSql());
        Assertions.assertEquals(answer[answerIdx], DateTimeExtractAndTransform.unixTimestamp(
                new VarcharLiteral("2001-12-21"),
                new VarcharLiteral("%Y-%m-%d")
        ).toSql());
    }

    @Test
    void testFoldNestedExpression() {
        assertRewriteExpression("makedate(year('2010-04-10'), dayofyear('2010-04-11'))", "'2010-04-11'");
        assertRewriteExpression("null in ('d', null)", "NULL");
        assertRewriteExpression("null not in ('d', null)", "NULL");
        assertRewriteExpression("'a' in ('d', null)", "NULL");
        assertRewriteExpression("'a' not in ('d', null)", "NULL");
        assertRewriteExpression("'a' in ('d', 'c')", "FALSE");
        assertRewriteExpression("'a' not in ('d', 'c')", "TRUE");
        assertRewriteExpression("'d' in ('d', 'c')", "TRUE");
        assertRewriteExpression("'d' not in ('d', 'c')", "FALSE");
        assertRewriteExpression("1 in (2, NULL, 3)", "NULL");
    }

    @Test
    void testFoldCastStringToDate() {
        assertRewriteExpression("cast('2021-01-01' as date)", "'2021-01-01'");
        assertRewriteExpression("cast('20210101' as date)", "'2021-01-01'");
        assertRewriteExpression("cast('2021-01-01T00:00:00' as date)", "'2021-01-01'");
        assertRewriteExpression("cast('2021-01-01' as datetime)", "'2021-01-01 00:00:00'");
        assertRewriteExpression("cast('20210101' as datetime)", "'2021-01-01 00:00:00'");
        assertRewriteExpression("cast('2021-01-01T00:00:00' as datetime)", "'2021-01-01 00:00:00'");
        assertRewriteExpression("cast ('2022-12-02 22:23:24.999999' as datetimev2(3))", "'2022-12-02 22:23:25.000'");
    }

    @Test
    void testStrictTemporalContainerCastOverflow() {
        SessionVariable sessionVariable = cascadesContext.getConnectContext().getSessionVariable();
        boolean oldStrictCast = sessionVariable.enableStrictCast;
        sessionVariable.enableStrictCast = false;
        try {
            List<Literal> expected = temporalLiteralContainers(new TimeStampNsLiteral("2024-01-01 00:00:00"));
            for (String date : ImmutableList.of("1600-01-01", "2500-01-01")) {
                for (Literal value : ImmutableList.of(new DateLiteral(date), new DateV2Literal(date),
                        new DateTimeV2Literal(date + " 00:00:00"))) {
                    List<Literal> containers = temporalLiteralContainers(value);
                    for (int i = 0; i < containers.size(); i++) {
                        Cast cast = new Cast(containers.get(i), expected.get(i).getDataType(), false, true);
                        CastException exception = Assertions.assertThrows(CastException.class,
                                () -> FoldConstantRuleOnFE.VISITOR_INSTANCE.rewrite(cast, context));
                        Assertions.assertTrue(exception.getMessage().contains("outside Int64 epoch nanosecond range"));
                    }
                }
            }
        } finally {
            sessionVariable.enableStrictCast = oldStrictCast;
        }
    }

    @Test
    void testStrictTemporalContainerCastValidValues() {
        SessionVariable sessionVariable = cascadesContext.getConnectContext().getSessionVariable();
        boolean oldStrictCast = sessionVariable.enableStrictCast;
        sessionVariable.enableStrictCast = false;
        try {
            List<Literal> expected = temporalLiteralContainers(new TimeStampNsLiteral("2024-01-01 00:00:00"));
            for (Literal value : ImmutableList.of(new DateLiteral("2024-01-01"), new DateV2Literal("2024-01-01"),
                    new DateTimeV2Literal("2024-01-01 00:00:00"))) {
                List<Literal> containers = temporalLiteralContainers(value);
                for (int i = 0; i < containers.size(); i++) {
                    Cast cast = new Cast(containers.get(i), expected.get(i).getDataType(), false, true);
                    Assertions.assertEquals(expected.get(i),
                            FoldConstantRuleOnFE.VISITOR_INSTANCE.rewrite(cast, context));
                }
            }
            ArrayType target = ArrayType.of(TimeStampNsType.INSTANCE);
            for (ArrayLiteral array : ImmutableList.of(new ArrayLiteral(ImmutableList.of()),
                    new ArrayLiteral(ImmutableList.of(new NullLiteral(DateTimeV2Type.MAX))))) {
                Expression result = FoldConstantRuleOnFE.VISITOR_INSTANCE.rewrite(
                        new Cast(array, target, false, true), context);
                Assertions.assertInstanceOf(ArrayLiteral.class, result);
                Assertions.assertEquals(target, result.getDataType());
            }
            Expression nonStrict = FoldConstantRuleOnFE.VISITOR_INSTANCE.rewrite(
                    new Cast(new ArrayLiteral(ImmutableList.of(new DateV2Literal("2500-01-01"))), target), context);
            Assertions.assertInstanceOf(ArrayLiteral.class, nonStrict);
            Assertions.assertTrue(((ArrayLiteral) nonStrict).getValue().get(0).isNullLiteral());
        } finally {
            sessionVariable.enableStrictCast = oldStrictCast;
        }
    }

    private List<Literal> temporalLiteralContainers(Literal value) {
        ArrayLiteral array = new ArrayLiteral(ImmutableList.of(value));
        MapLiteral map = new MapLiteral(ImmutableMap.of(new IntegerLiteral(1), value));
        return ImmutableList.of(array, new ArrayLiteral(ImmutableList.of(array)), map,
                new MapLiteral(ImmutableMap.of(value, new IntegerLiteral(1))),
                new StructLiteral(ImmutableList.of(value)),
                new ArrayLiteral(ImmutableList.of(new StructLiteral(ImmutableList.of(map)))));
    }

    @Test
    void testFloatingPointTimestampNsCastUsesDorisDecimalFormat() {
        List<Literal> inputs = ImmutableList.of(new FloatLiteral(20240229123456.125f),
                new DoubleLiteral(20240229123456.125), new FloatLiteral(20240230f));
        List<Literal> expected = ImmutableList.of(new TimeStampNsLiteral("2024-02-28 00:00:00"),
                new TimeStampNsLiteral("2024-02-29 12:34:56.125000000"),
                new NullLiteral(TimeStampNsType.INSTANCE));
        for (int i = 0; i < inputs.size(); i++) {
            Literal value = inputs.get(i);
            Cast scalar = new Cast(value, TimeStampNsType.INSTANCE);
            Assertions.assertEquals(expected.get(i), FoldConstantRuleOnFE.evaluateWithoutContext(scalar));
            if (!expected.get(i).isNullLiteral()) {
                List<Literal> containers = temporalLiteralContainers(value);
                List<Literal> targets = temporalLiteralContainers(expected.get(i));
                for (int j = 0; j < containers.size(); j++) {
                    Cast container = new Cast(containers.get(j), targets.get(j).getDataType(), false, true);
                    Assertions.assertEquals(targets.get(j), FoldConstantRuleOnFE.evaluateWithoutContext(container));
                }
            }
        }
    }

    @Test
    void testCheckCastBeforeConstantFolding() {
        SessionVariable sessionVariable = cascadesContext.getConnectContext().getSessionVariable();
        try {
            for (boolean strictCast : new boolean[] {false, true}) {
                sessionVariable.enableStrictCast = strictCast;
                for (boolean skipFoldConstant : new boolean[] {false, true}) {
                    sessionVariable.setDebugSkipFoldConstant(skipFoldConstant);
                    assertInvalidCast(
                            "cast(cast('2024-02-29 12:34:56.123456789' as timestamp_ns) as smallint)",
                            "cannot cast timestamp_ns to SMALLINT");
                    assertInvalidCast(
                            "try_cast(cast('2024-02-29 12:34:56.123456789' as timestamp_ns) as smallint)",
                            "cannot cast timestamp_ns to SMALLINT");
                }
            }

            sessionVariable.enableStrictCast = true;
            sessionVariable.setDebugSkipFoldConstant(false);
            assertInvalidCast(
                    "cast(cast('2024-02-29 12:34:56.123456789' as timestamp_ns) as double)",
                    "cannot cast timestamp_ns to DOUBLE");
            assertInvalidCast(
                    "cast(cast('2024-02-29' as datev2) as double)",
                    "cannot cast DATEV2 to DOUBLE");

            sessionVariable.enableStrictCast = false;
            sessionVariable.setEnableFoldConstantByBe(true);
            assertInvalidCast(
                    "cast(cast('2024-02-29 12:34:56.123456789' as timestamp_ns) as smallint)",
                    "cannot cast timestamp_ns to SMALLINT");
        } finally {
            sessionVariable.enableStrictCast = false;
            sessionVariable.setDebugSkipFoldConstant(false);
            sessionVariable.setEnableFoldConstantByBe(false);
        }
    }

    @Test
    void testShortCircuitIfDoesNotFoldUnselectedBranch() {
        SessionVariable sessionVariable = cascadesContext.getConnectContext().getSessionVariable();
        try {
            sessionVariable.enableStrictCast = true;
            executor = new ExpressionRuleExecutor(ImmutableList.of(
                    bottomUp(FoldConstantRule.INSTANCE)));
            Expression invalidCast = new Cast(new StringLiteral("not-an-int"), IntegerType.INSTANCE);
            Expression guarded = new ShortCircuitIf(
                    BooleanLiteral.TRUE, new IntegerLiteral(7), invalidCast);

            Assertions.assertEquals(new IntegerLiteral(7), executor.rewrite(guarded, context));
            Assertions.assertEquals(new IntegerLiteral(7),
                    FoldConstantRuleOnFE.VISITOR_INSTANCE.rewrite(guarded, context));
        } finally {
            sessionVariable.enableStrictCast = false;
        }
    }

    @Test
    void testFoldTypeOfNullLiteral() {
        String actualExpression = "append_trailing_char_if_absent(cast(version() as varchar), cast(null as varchar))";
        ExpressionRewriteContext context = new ExpressionRewriteContext(
                MemoTestUtils.createCascadesContext(new UnboundRelation(new RelationId(1), ImmutableList.of("test_table"))));
        NereidsParser parser = new NereidsParser();
        Expression e1 = parser.parseExpression(actualExpression);
        e1 = new ExpressionNormalization().rewrite(ExpressionAnalyzer.FUNCTION_ANALYZER_RULE.rewrite(e1, context), context);
        Assertions.assertTrue(e1.getDataType() instanceof VarcharType);
    }

    @Test
    void testFoldNvl() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                ExpressionAnalyzer.FUNCTION_ANALYZER_RULE,
                bottomUp(
                        FoldConstantRule.INSTANCE,
                        SimplifyConditionalFunction.INSTANCE
                )
        ));

        assertRewriteExpression("nvl(NULL, 1)", "1");
        assertRewriteExpression("nvl(NULL, NULL)", "NULL");
        assertRewriteAfterTypeCoercion("nvl(IA, NULL)", "IA");
        assertRewriteAfterTypeCoercion("nvl(IA, IA)", "IA");
        assertRewriteAfterTypeCoercion("nvl(IA, 1)", "ifnull(IA, 1)");

        Expression foldNvl = executor.rewrite(
                PARSER.parseExpression("nvl(cast('2025-04-17' as datetime(0)), cast('2025-04-18 01:02:03.123456' as datetime(6)))"),
                context
        );
        Assertions.assertEquals(new DateTimeV2Literal(DateTimeV2Type.of(6), "2025-04-17"), foldNvl);
    }

    @Test
    void testFoldNullIf() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(
                        FoldConstantRule.INSTANCE
                )
        ));
        assertRewriteAfterTypeCoercion("nullif(a, b)", "nullif(a, b)");
        assertRewriteAfterTypeCoercion("nullif(a, a)", "null");
        assertRewriteAfterTypeCoercion("nullif(a, null)", "a");
        assertRewriteAfterTypeCoercion("nullif(null, a)", "null");
        assertRewriteAfterTypeCoercion("nullif(1, 1)", "null");
        assertRewriteAfterTypeCoercion("nullif(1, 2)", "1");
    }

    @Test
    void testNonFoldable() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(
                        FoldConstantRule.INSTANCE
                )
        ));
        assertRewriteAfterTypeCoercion("random(0, 1)", "random(0, 1)");
        assertRewriteAfterTypeCoercion("sum(1 + 2)", "sum(3)");
        assertRewriteAfterTypeCoercion("explode([1, 2, 3])", "explode([1, 2, 3])");
    }

    private void assertRewriteExpression(String actualExpression, String expectedExpression) {
        ExpressionRewriteContext context = new ExpressionRewriteContext(
                MemoTestUtils.createCascadesContext(new UnboundRelation(new RelationId(1), ImmutableList.of("test_table"))));

        NereidsParser parser = new NereidsParser();
        Expression e1 = parser.parseExpression(actualExpression);
        e1 = new ExpressionNormalization().rewrite(ExpressionAnalyzer.FUNCTION_ANALYZER_RULE.rewrite(e1, context), context);
        Assertions.assertEquals(expectedExpression, e1.toSql());
    }

    private void assertInvalidCast(String expression, String expectedMessage) {
        Expression analyzed = ExpressionAnalyzer.FUNCTION_ANALYZER_RULE.rewrite(
                PARSER.parseExpression(expression), context);
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> new ExpressionNormalization().rewrite(analyzed, context));
        Assertions.assertEquals(expectedMessage, exception.getMessage());
    }
}
