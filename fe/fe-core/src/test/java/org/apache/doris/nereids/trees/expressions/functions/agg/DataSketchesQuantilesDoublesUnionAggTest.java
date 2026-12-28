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

package org.apache.doris.nereids.trees.expressions.functions.agg;

import org.apache.doris.common.FeConstants;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.CheckLegalityAfterRewrite;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.FlightSqlPlaceholder;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.RewriteWhenAnalyze;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Crc32;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.PreparePlaceholderLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.HllType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

class DataSketchesQuantilesDoublesUnionAggTest {
    private static final SlotReference SKETCH = SlotReference.of("sketch", StringType.INSTANCE);
    private static final DoubleLiteral MEDIAN = new DoubleLiteral(0.5);

    @Test
    void testInputTypesAndNullability() {
        for (Expression sketch : ImmutableList.of(SKETCH, SlotReference.of("v", VarcharType.SYSTEM_DEFAULT),
                SlotReference.of("b", VarBinaryType.INSTANCE), new NullLiteral())) {
            DataSketchesQuantilesDoublesUnionAgg agg = new DataSketchesQuantilesDoublesUnionAgg(sketch, MEDIAN);
            agg.checkLegalityBeforeTypeCoercion();
            Assertions.assertTrue(agg.nullable());
            Assertions.assertEquals(DoubleType.INSTANCE, agg.getDataType());
            Assertions.assertEquals(ImmutableList.of(StringType.INSTANCE), agg.intermediateTypes());
            Assertions.assertFalse(agg instanceof RollUpTrait);
        }
        for (Expression sketch : ImmutableList.of(new IntegerLiteral(1), SlotReference.of("c", new CharType(8)),
                SlotReference.of("hll", HllType.INSTANCE))) {
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(sketch, MEDIAN).checkLegalityBeforeTypeCoercion());
        }
    }

    @Test
    void testCanonicalParameters() {
        DataSketchesQuantilesDoublesUnionAgg agg = new DataSketchesQuantilesDoublesUnionAgg(SKETCH,
                new DecimalV3Literal(new BigDecimal("0.50")), new StringLiteral("eXclusive"));
        agg.checkLegalityBeforeTypeCoercion();
        Expression bound = agg.rewriteWhenAnalyze();
        Assertions.assertEquals(MEDIAN, bound.child(1));
        Assertions.assertEquals(new VarcharLiteral("EXCLUSIVE"), bound.child(2));
        Expression zero = new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new DoubleLiteral(-0.0))
                .rewriteWhenAnalyze();
        Assertions.assertEquals(0L, Double.doubleToRawLongBits(((DoubleLiteral) zero.child(1)).getValue()));
    }

    @Test
    void testInvalidParameters() {
        for (Expression rank : ImmutableList.of(new NullLiteral(), BooleanLiteral.TRUE, new StringLiteral("0.5"),
                SlotReference.of("rank", DoubleType.INSTANCE))) {
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(SKETCH, rank).checkLegalityBeforeTypeCoercion());
        }
        for (double rank : new double[] {-0.1, 1.1, Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY}) {
            DataSketchesQuantilesDoublesUnionAgg agg =
                    new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new DoubleLiteral(rank));
            Assertions.assertThrows(AnalysisException.class, agg::rewriteWhenAnalyze);
        }
        for (Expression criteria : ImmutableList.of(new NullLiteral(), new IntegerLiteral(64), SKETCH)) {
            DataSketchesQuantilesDoublesUnionAgg agg =
                    new DataSketchesQuantilesDoublesUnionAgg(SKETCH, MEDIAN, criteria);
            Assertions.assertThrows(AnalysisException.class, agg::checkLegalityBeforeTypeCoercion);
        }
        Assertions.assertThrows(AnalysisException.class, () -> new DataSketchesQuantilesDoublesUnionAgg(
                SKETCH, MEDIAN, new StringLiteral("unknown")).rewriteWhenAnalyze());
    }

    @Test
    void testBeFoldableParametersDeferredUntilPostRewrite() {
        Expression beRank = new Add(MEDIAN, new Cast(new Crc32(new VarcharLiteral("")), DoubleType.INSTANCE));
        Expression beCriteria = new Cast(new Crc32(new VarcharLiteral("")), VarcharType.SYSTEM_DEFAULT);
        DataSketchesQuantilesDoublesUnionAgg agg =
                new DataSketchesQuantilesDoublesUnionAgg(SKETCH, beRank, beCriteria);
        agg.checkLegalityBeforeTypeCoercion();
        Assertions.assertSame(agg, agg.rewriteWhenAnalyze());
        Assertions.assertThrows(AnalysisException.class,
                () -> CheckLegalityAfterRewrite.INSTANCE.rewrite(agg, null));

        DataSketchesQuantilesDoublesUnionAgg onlyBeCriteria =
                new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new DoubleLiteral(-0.0), beCriteria);
        onlyBeCriteria.checkLegalityBeforeTypeCoercion();
        Expression partiallyCanonical = onlyBeCriteria.rewriteWhenAnalyze();
        Assertions.assertEquals(0L,
                Double.doubleToRawLongBits(((DoubleLiteral) partiallyCanonical.child(1)).getValue()));
        Assertions.assertSame(beCriteria, partiallyCanonical.child(2));
        Assertions.assertThrows(AnalysisException.class,
                () -> CheckLegalityAfterRewrite.INSTANCE.rewrite(partiallyCanonical, null));

        Expression checked = CheckLegalityAfterRewrite.INSTANCE.rewrite(
                new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new DoubleLiteral(-0.0),
                        new StringLiteral("exclusive")), null);
        Assertions.assertEquals(new DoubleLiteral(-0.0), checked.child(1));
        Assertions.assertEquals(new StringLiteral("exclusive"), checked.child(2));
        Assertions.assertThrows(AnalysisException.class, () -> CheckLegalityAfterRewrite.INSTANCE.rewrite(
                new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new DoubleLiteral(2.0)), null));
        Assertions.assertThrows(AnalysisException.class, () -> CheckLegalityAfterRewrite.INSTANCE.rewrite(
                new DataSketchesQuantilesDoublesUnionAgg(SKETCH, MEDIAN, new StringLiteral("invalid")), null));
    }

    @Test
    void testDistinctSurvivesRewritesAndIsRejected() {
        DataSketchesQuantilesDoublesUnionAgg agg = new DataSketchesQuantilesDoublesUnionAgg(SKETCH, MEDIAN);
        DataSketchesQuantilesDoublesUnionAgg distinct = agg.withDistinctAndChildren(true, agg.children());
        Assertions.assertTrue(distinct.isDistinct());
        Assertions.assertThrows(AnalysisException.class, distinct::checkLegalityBeforeTypeCoercion);
        Assertions.assertThrows(AnalysisException.class, distinct::checkLegalityAfterRewrite);
    }

    @Test
    void testFlightSqlPrepareDefersUnboundParameters() {
        boolean savedRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            ConnectContext ctx = ConnectContext.forFlight("test-peer");
            StatementContext stmtCtx = new StatementContext();
            stmtCtx.setPrepareStage(true);
            ctx.setStatementContext(stmtCtx);
            ctx.setThreadLocalInfo();

            FlightSqlPlaceholder rankParam =
                    new FlightSqlPlaceholder(stmtCtx.getNextPlaceholderId(), DoubleType.INSTANCE);
            FlightSqlPlaceholder criteriaParam =
                    new FlightSqlPlaceholder(stmtCtx.getNextPlaceholderId(), VarcharType.SYSTEM_DEFAULT);
            DataSketchesQuantilesDoublesUnionAgg agg =
                    new DataSketchesQuantilesDoublesUnionAgg(SKETCH, rankParam, criteriaParam);

            agg.checkLegalityBeforeTypeCoercion();
            Assertions.assertSame(agg, agg.rewriteWhenAnalyze());
            agg.checkLegalityAfterRewrite();
            Expression bound = TypeCoercionUtils.processBoundFunction(agg);
            Assertions.assertSame(bound, ((RewriteWhenAnalyze) bound).rewriteWhenAnalyze());

            DataSketchesQuantilesDoublesUnionAgg distinct = agg.withDistinctAndChildren(true, agg.children());
            Assertions.assertThrows(AnalysisException.class, distinct::checkLegalityBeforeTypeCoercion);
            Assertions.assertThrows(AnalysisException.class, distinct::checkLegalityAfterRewrite);
            Expression boundDistinct = TypeCoercionUtils.processBoundFunction(distinct);
            Assertions.assertThrows(AnalysisException.class,
                    ((RewriteWhenAnalyze) boundDistinct)::rewriteWhenAnalyze);

            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new DoubleLiteral(2.0))
                            .rewriteWhenAnalyze());

            DataSketchesQuantilesDoublesUnionAgg badRankWithCriteriaParam =
                    new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new DoubleLiteral(2.0), criteriaParam);
            Assertions.assertThrows(AnalysisException.class, badRankWithCriteriaParam::rewriteWhenAnalyze);
            Expression coercedBadRank = TypeCoercionUtils.processBoundFunction(badRankWithCriteriaParam);
            Assertions.assertThrows(AnalysisException.class,
                    ((RewriteWhenAnalyze) coercedBadRank)::rewriteWhenAnalyze);
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(SKETCH, rankParam, new StringLiteral("UNKNOWN"))
                            .rewriteWhenAnalyze());
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(
                            SKETCH, SlotReference.of("r", DoubleType.INSTANCE), criteriaParam)
                            .rewriteWhenAnalyze());

            stmtCtx.setPrepareStage(false);
            Assertions.assertThrows(AnalysisException.class, agg::checkLegalityBeforeTypeCoercion);
            Assertions.assertThrows(AnalysisException.class, agg::rewriteWhenAnalyze);
        } finally {
            ConnectContext.remove();
            FeConstants.runningUnitTest = savedRunningUnitTest;
        }
    }

    @Test
    void testMysqlPrepareDefersPlaceholderParameters() {
        boolean savedRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            ConnectContext ctx = new ConnectContext();
            StatementContext stmtCtx = new StatementContext();
            stmtCtx.setPrepareStage(true);
            ImmutableList<Placeholder> placeholders = ImmutableList.of(
                    new Placeholder(stmtCtx.getNextPlaceholderId()),
                    new Placeholder(stmtCtx.getNextPlaceholderId()),
                    new Placeholder(stmtCtx.getNextPlaceholderId()));
            stmtCtx.setPlaceholders(placeholders);
            ctx.setStatementContext(stmtCtx);
            ctx.setThreadLocalInfo();

            DataSketchesQuantilesDoublesUnionAgg agg = new DataSketchesQuantilesDoublesUnionAgg(
                    SKETCH, new PreparePlaceholderLiteral("0"), new PreparePlaceholderLiteral("1"));
            agg.checkLegalityBeforeTypeCoercion();
            Assertions.assertSame(agg, agg.rewriteWhenAnalyze());
            agg.checkLegalityAfterRewrite();

            DataSketchesQuantilesDoublesUnionAgg castRank = new DataSketchesQuantilesDoublesUnionAgg(
                    SKETCH, new Cast(new PreparePlaceholderLiteral("2"), DoubleType.INSTANCE));
            castRank.checkLegalityBeforeTypeCoercion();
            Assertions.assertSame(castRank, castRank.rewriteWhenAnalyze());
            castRank.checkLegalityAfterRewrite();

            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new DoubleLiteral(2.0))
                            .rewriteWhenAnalyze());
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(SKETCH, new StringLiteral("0"))
                            .checkLegalityBeforeTypeCoercion());
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(
                            SKETCH, new PreparePlaceholderLiteral("0"), new StringLiteral("UNKNOWN"))
                            .rewriteWhenAnalyze());
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(
                            SKETCH, SlotReference.of("r", DoubleType.INSTANCE)).checkLegalityBeforeTypeCoercion());
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(
                            SKETCH, new PreparePlaceholderLiteral("0"), SKETCH).checkLegalityBeforeTypeCoercion());
            Assertions.assertThrows(AnalysisException.class,
                    () -> new DataSketchesQuantilesDoublesUnionAgg(
                            new IntegerLiteral(1), new PreparePlaceholderLiteral("0"))
                            .checkLegalityBeforeTypeCoercion());
            DataSketchesQuantilesDoublesUnionAgg distinct = agg.withDistinctAndChildren(true, agg.children());
            Assertions.assertThrows(AnalysisException.class, distinct::checkLegalityBeforeTypeCoercion);

            stmtCtx.setPrepareStage(false);
            Assertions.assertThrows(AnalysisException.class, agg::checkLegalityBeforeTypeCoercion);
            Assertions.assertThrows(AnalysisException.class, agg::rewriteWhenAnalyze);
            Assertions.assertThrows(AnalysisException.class, castRank::rewriteWhenAnalyze);
        } finally {
            ConnectContext.remove();
            FeConstants.runningUnitTest = savedRunningUnitTest;
        }
    }
}
