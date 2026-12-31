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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.generator.Stack;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ToBitmapWithCheck;
import org.apache.doris.nereids.trees.expressions.functions.scalar.WidthBucket;
import org.apache.doris.nereids.trees.expressions.functions.window.Ntile;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class SPMUnifiedPayloadTest {
    private static boolean matches(String bind, String caller) {
        LogicalPlan parameterized = SPMPlanner.rebuildParameterizedBindPlan(bind, 0);
        Map<Long, Expression> values = new HashMap<>();
        return SPMPlanTreeSupport.check(parameterized, new NereidsParser().parseSingle(caller), values);
    }

    @Test
    void ordinaryExpressionsUseTheSameParameterizerInBothCarriers() {
        for (String query : List.of(
                "SELECT * REPLACE(LENGTH(s)+1 AS k) FROM t",
                "SELECT * FROM (VALUES (LENGTH('abc')+1),(LENGTH('de')+2)) v")) {
            LogicalPlan plan = new NereidsParser().parseSingle(query);
            Assertions.assertTrue(SPMFreezeShape.supports(plan), query);
            LogicalPlan parameterized = SPMPlanner.rebuildParameterizedBindPlan(query, 0);
            int expected = query.contains("REPLACE") ? 1 : 4;
            Assertions.assertEquals(expected, SPMPlanTreeSupport.collectPlaceholderIds(parameterized).size());
        }
    }

    @Test
    void payloadUsesOrdinaryTypeDomainsButRetainsContainerIdentity() {
        String replace = "SELECT * REPLACE(LENGTH(s)+1 AS k) FROM t";
        Assertions.assertTrue(matches(replace, replace.replace("+1", "+2.00")));
        Assertions.assertFalse(matches(replace, replace.replace("+1", "+'2'")));
        Assertions.assertFalse(matches(replace, replace.replace("AS k", "AS j")));
        String values = "SELECT * FROM (VALUES (1),(2)) v";
        Assertions.assertTrue(matches(values, "SELECT * FROM (VALUES (1.00),(2.00)) v"));
        Assertions.assertFalse(matches(values, "SELECT * FROM (VALUES ('1'),(2)) v"));
        Assertions.assertFalse(matches(values, "SELECT * FROM (VALUES (1,2)) v"));
    }

    @Test
    void firstValuesRowLabelsParticipateInOrdinaryDerivedOutputHandling() {
        NereidsParser parser = new NereidsParser();
        LogicalPlan frozen = parser.parseSingle("SELECT v AS `LENGTH('abc')+1` FROM t");
        LogicalPlan caller = parser.parseSingle(
                "SELECT * FROM (VALUES (LENGTH('abcd')+2),(LENGTH('de')+3)) v");
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(frozen, caller);
        Assertions.assertTrue(aligned.treeString().contains("LENGTH('abcd')+2"), aligned.treeString());
        Assertions.assertFalse(aligned.treeString().contains("LENGTH('abc')+1"), aligned.treeString());
        String reference = "SELECT `LENGTH('abc')+1` AS v FROM (VALUES (LENGTH('abc')+1)) t";
        Assertions.assertTrue(matches(reference, reference));
        Assertions.assertFalse(matches(reference, reference.replace("(LENGTH('abc')+1)", "(LENGTH('abcd')+2)")));
    }

    @Test
    void typedJsonPathsAreRuntimeStringsOnlyForSinglePathExtractors() {
        String query = "SELECT get_json_int(j,'$.v') FROM t";
        Assertions.assertTrue(matches(query, query.replace("$.v", "$.w")));
        Assertions.assertFalse(matches(query, query.replace("'$.v'", "1")));
        Assertions.assertFalse(matches(query, query.replace("'$.v'", "NULL")));
        for (String fixed : List.of("SELECT json_extract(j,'$.v') FROM t",
                "SELECT jsonb_extract(j,'$.v','$.w') FROM t", "SELECT json_extract_isnull(j,'$.v') FROM t")) {
            Assertions.assertTrue(matches(fixed, fixed), fixed);
            Assertions.assertFalse(matches(fixed, fixed.replace("$.v", "$.x")), fixed);
        }
    }

    @Test
    void foldingHelpersRequireAnActualLiteral() {
        IntegerLiteral one = new IntegerLiteral(1);
        Expression parameter = new Abs(SpmConstVar.of(1, one));
        Optional<ExpressionRewriteContext> context = Optional.of(
                new ExpressionRewriteContext(MemoTestUtils.createCascadesContext("SELECT 1")));
        Assertions.assertTrue(parameter.isConstant());
        Assertions.assertFalse(parameter.foldable());
        Assertions.assertSame(parameter, ExpressionUtils.foldConstantArgument(parameter));
        Assertions.assertTrue(ExpressionUtils.checkConstantExpr(parameter, context).isEmpty());

        Expression ordinary = new Abs(one);
        Assertions.assertTrue(ExpressionUtils.foldConstantArgument(ordinary).isLiteral());
        Assertions.assertTrue(ExpressionUtils.checkConstantExpr(ordinary, context).isPresent());
    }

    @Test
    void constantCheckRestoresOnlyTheValidationCopy() {
        IntegerLiteral one = new IntegerLiteral(1);
        SpmConstVar count = new SpmConstVar(1, one);
        WidthBucket bucket = new WidthBucket(one, one, new IntegerLiteral(10), new Add(count, one));
        bucket.checkLegalityBeforeTypeCoercion();
        Expression checked = SpmConstVar.forConstantCheck(bucket);
        checked.checkLegalityBeforeTypeCoercion();
        checked.checkLegalityAfterRewrite();
        Assertions.assertEquals(new Add(one, one), checked.child(3));
        Assertions.assertSame(count, bucket.child(3).child(0));
        Assertions.assertTrue(count.isConstant());
        Assertions.assertFalse(count.foldable());
        Assertions.assertSame(bucket, SPMOptimizer.forLegalityCheck(bucket));
        Assertions.assertSame(checked, SpmConstVar.forConstantCheck(checked));

        Cast offset = new Cast(count, BigIntType.INSTANCE).withSpmImplicitCoercion();
        Cast restored = (Cast) SpmConstVar.forConstantCheck(offset);
        Assertions.assertTrue(restored.foldable());
        Assertions.assertSame(one, restored.child());
        Assertions.assertEquals(BigIntType.INSTANCE, restored.getDataType());
        Assertions.assertTrue(offset.isSpmImplicitCoercion());
        Assertions.assertSame(count, offset.child());

        Ntile zero = new Ntile(new SpmConstVar(2, new IntegerLiteral(0)));
        Expression invalid = SpmConstVar.forConstantCheck(zero);
        Assertions.assertThrows(AnalysisException.class, invalid::checkLegalityBeforeTypeCoercion);
        Assertions.assertThrows(AnalysisException.class, invalid::checkLegalityAfterRewrite);
    }

    @Test
    void fixedStackRowCountRemainsEvaluable() {
        Cast rows = new Cast(new TinyIntLiteral((byte) 2), IntegerType.INSTANCE).withSpmImplicitCoercion();
        SpmConstVar value = SpmConstVar.of(1, new IntegerLiteral(1));
        Stack stack = new Stack(rows, value, new IntegerLiteral(2), new IntegerLiteral(3));
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Stack aligned = (Stack) TypeCoercionUtils.processBoundFunction(stack);
            Assertions.assertEquals(2, aligned.getOutputColumnCount());
            Assertions.assertSame(value, aligned.child(1));
            Assertions.assertSame(rows, stack.child(0));
            Assertions.assertFalse(rows.foldable());
            Assertions.assertSame(value, stack.child(1));
        }
    }

    @Test
    void parameterizedOneRowValueIsUniformButUnknown() {
        SpmConstVar marker = SpmConstVar.of(1, new IntegerLiteral(8));
        Alias value = new Alias(new ExprId(1), new Add(marker, new IntegerLiteral(2)), "v");
        LogicalOneRowRelation input = new LogicalOneRowRelation(new RelationId(1), List.of(value));
        Assertions.assertTrue(input.getLogicalProperties().getTrait().isUniform(value.toSlot()));
        Assertions.assertTrue(input.getLogicalProperties().getTrait().getUniformValue(value.toSlot()).isEmpty());
    }

    @Test
    void widthBucketUsesOrdinaryExpressionShapes() {
        for (String query : List.of("SELECT * REPLACE(abs(width_bucket(k+1,0,10,4)) AS k) FROM t",
                "SELECT * FROM (VALUES (width_bucket(1,0,10,4))) v")) {
            Assertions.assertTrue(SPMFreezeShape.supports(new NereidsParser().parseSingle(query)), query);
            Assertions.assertTrue(matches(query, query.replace("1,0,10,4", "2,0,10,128")), query);
            Assertions.assertTrue(matches(query, query.replace(",4)", ",4.0)")), query);
            Assertions.assertTrue(matches(query, query.replace(",0,", ",0.5,")), query);
            Assertions.assertFalse(matches(query, query.replace(",4)", ",2+2)")), query);
            Assertions.assertFalse(matches(query, query.replace(",4)", ",k)")), query);
        }
    }

    @Test
    void dateFormatFixesTheReturnTypeButDateTextCanChange() {
        for (String format : List.of("'%Y-%m-%d'", "concat('%Y-', '%m-%d')")) {
            String query = "SELECT CAST(COALESCE(STR_TO_DATE('2024-01-02', " + format
                    + "), NULL) AS STRING) AS v";
            LogicalPlan plan = SPMPlanner.rebuildParameterizedBindPlan(query, 0);
            Assertions.assertEquals(2, SPMPlanTreeSupport.collectPlaceholderIds(plan).size(),
                    "date text and fixed NULL, excluding the format");
            Assertions.assertTrue(matches(query, query.replace("2024-01-02", "2024-02-03")));
            Assertions.assertFalse(matches(query, query.replace("NULL", "DATE '2024-02-03'")));
            Assertions.assertFalse(matches(query, query.replace("%m-%d", "%m-%d %H:%i:%s")));
        }
    }

    @Test
    void captureRejectsBoundNonMovableFunctionsInsideProjections() {
        for (Expression function : List.of(new AssertTrue(BooleanLiteral.FALSE, new StringLiteral("unused")),
                new ToBitmapWithCheck(new IntegerLiteral(-1)))) {
            LogicalPlan plan = new LogicalOneRowRelation(new RelationId(1),
                    List.of(new Alias(new ExprId(1), function, "v")));
            Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> SPMFreezeShape.checkBoundFunctions(plan));
        }
    }

    @Test
    void allowRowCheckOnlyInTheProjectOfACorrelatedScalarApply() {
        LogicalOneRowRelation input = new LogicalOneRowRelation(new RelationId(1),
                List.of(new Alias(new ExprId(1), new IntegerLiteral(1), "k")));
        LogicalOneRowRelation sub = new LogicalOneRowRelation(new RelationId(2),
                List.of(new Alias(new ExprId(2), new IntegerLiteral(2), "v")));
        LogicalApply<?, ?> scalar = new LogicalApply<>(input.getOutput(), LogicalApply.SubQueryType.SCALAR_SUBQUERY,
                false, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), true, false, input, sub);
        Alias check = new Alias(new ExprId(3),
                new AssertTrue(BooleanLiteral.TRUE, new StringLiteral("scalar")), "check");
        LogicalProject<?> project = new LogicalProject<>(List.of(check), scalar);
        Assertions.assertDoesNotThrow(() -> SPMFreezeShape.checkBoundFunctions(project));
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> SPMFreezeShape.checkBoundFunctions(new LogicalProject<>(List.of(check), project)));
    }

    @Test
    void genericShapeChecksAlsoApplyInsideCarriers() {
        NereidsParser parser = new NereidsParser();
        for (String query : List.of(
                "SELECT * REPLACE(abs(width_bucket(k+1,0,10,2+2)) AS k) FROM t",
                "SELECT * FROM (VALUES (width_bucket(1,0,10,4.0))) v")) {
            Assertions.assertTrue(SPMFreezeShape.supports(parser.parseSingle(query)), query);
        }
        for (String query : List.of("SELECT * REPLACE(ai_sentiment(s) AS k) FROM t",
                "SELECT * FROM (VALUES (ai_sentiment('x'))) v")) {
            Assertions.assertFalse(SPMFreezeShape.supports(parser.parseSingle(query)), query);
        }
    }
}
