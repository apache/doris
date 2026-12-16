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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.IvmPlanSignatureFunc;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;

class IvmPlanSignatureFuncTest {

    @Test
    void testNonConstantArgumentRejected() {
        SlotReference col = new SlotReference("mv_col", VarcharType.SYSTEM_DEFAULT, false);
        IvmPlanSignatureFunc func = new IvmPlanSignatureFunc(col);
        ExpressionRewriteContext ctx = mockRewriteContext(new ConnectContext());

        AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                () -> FoldConstantRuleOnFE.PATTERN_MATCH_INSTANCE.visitIvmPlanSignatureFunc(func, ctx));
        Assertions.assertTrue(ex.getMessage().contains("constant string argument"));
    }

    @Test
    void testNullArgumentReturnsNullLiteral() {
        IvmPlanSignatureFunc func = new IvmPlanSignatureFunc(new NullLiteral(VarcharType.SYSTEM_DEFAULT));
        ExpressionRewriteContext ctx = mockRewriteContext(new ConnectContext());

        Expression result = FoldConstantRuleOnFE.PATTERN_MATCH_INSTANCE.visitIvmPlanSignatureFunc(func, ctx);
        Assertions.assertInstanceOf(NullLiteral.class, result);
        Assertions.assertEquals(StringType.INSTANCE, result.getDataType());
    }

    @Test
    void testFoldToCanonicalStringOrNull() {
        ConnectContext connectContext = new ConnectContext();
        StatementContext stmtCtx = Mockito.mock(StatementContext.class);
        SqlCacheContext sqlCacheContext = Mockito.mock(SqlCacheContext.class);
        Mockito.when(stmtCtx.getSqlCacheContext()).thenReturn(Optional.of(sqlCacheContext));
        ExpressionRewriteContext ctx = mockRewriteContext(connectContext, stmtCtx);

        try (MockedStatic<IvmPlanSignEvaluator> evaluator = Mockito.mockStatic(IvmPlanSignEvaluator.class)) {
            evaluator.when(() -> IvmPlanSignEvaluator.evaluate(connectContext, stmtCtx, "mv1"))
                    .thenReturn(Optional.of("TABLE_SINK:\n  __DORIS_IVM_ROW_ID_COL__: INT"));
            evaluator.when(() -> IvmPlanSignEvaluator.evaluate(connectContext, stmtCtx, "internal.db1.mv_dup"))
                    .thenReturn(Optional.empty());

            Expression result = FoldConstantRuleOnFE.PATTERN_MATCH_INSTANCE.visitIvmPlanSignatureFunc(
                    new IvmPlanSignatureFunc(new VarcharLiteral("mv1")), ctx);
            Assertions.assertEquals(new StringLiteral("TABLE_SINK:\n  __DORIS_IVM_ROW_ID_COL__: INT"), result);
            Mockito.verify(sqlCacheContext).setCannotProcessExpression(true);

            Expression dupResult = FoldConstantRuleOnFE.PATTERN_MATCH_INSTANCE.visitIvmPlanSignatureFunc(
                    new IvmPlanSignatureFunc(new VarcharLiteral("internal.db1.mv_dup")), ctx);
            Assertions.assertInstanceOf(NullLiteral.class, dupResult);
            Assertions.assertEquals(StringType.INSTANCE, dupResult.getDataType());
        }
    }

    @Test
    void testParseQualifiedNameValidForms() {
        Assertions.assertEquals(Collections.singletonList("mv1"),
                IvmPlanSignEvaluator.parseQualifiedName("mv1"));
        Assertions.assertEquals(Arrays.asList("db1", "mv1"),
                IvmPlanSignEvaluator.parseQualifiedName("db1.mv1"));
        Assertions.assertEquals(Arrays.asList("internal", "db1", "mv1"),
                IvmPlanSignEvaluator.parseQualifiedName("internal.db1.mv1"));
        Assertions.assertEquals(Arrays.asList("internal", "db1", "mv1"),
                IvmPlanSignEvaluator.parseQualifiedName(" `internal` . `db1` . `mv1` "));
        Assertions.assertEquals(Collections.singletonList("sig`mv"),
                IvmPlanSignEvaluator.parseQualifiedName("`sig``mv`"));
        Assertions.assertEquals(Arrays.asList("db`1", "sig`mv"),
                IvmPlanSignEvaluator.parseQualifiedName("`db``1`.`sig``mv`"));
    }

    @Test
    void testParseQualifiedNameRejectsMalformedInput() {
        Assertions.assertThrows(AnalysisException.class,
                () -> IvmPlanSignEvaluator.parseQualifiedName(""));
        Assertions.assertThrows(AnalysisException.class,
                () -> IvmPlanSignEvaluator.parseQualifiedName("db1."));
        Assertions.assertThrows(AnalysisException.class,
                () -> IvmPlanSignEvaluator.parseQualifiedName(".mv1"));
        Assertions.assertThrows(AnalysisException.class,
                () -> IvmPlanSignEvaluator.parseQualifiedName("a.b.c.d"));
        Assertions.assertThrows(AnalysisException.class,
                () -> IvmPlanSignEvaluator.parseQualifiedName("`db1.mv1"));
        Assertions.assertThrows(AnalysisException.class,
                () -> IvmPlanSignEvaluator.parseQualifiedName("`db1`extra.mv1"));
    }

    @Test
    void testPrepareStageDefersEvaluation() {
        ConnectContext connectContext = new ConnectContext();
        StatementContext stmtCtx = Mockito.mock(StatementContext.class);
        Mockito.when(stmtCtx.isPrepareStage()).thenReturn(true);
        ExpressionRewriteContext ctx = mockRewriteContext(connectContext, stmtCtx);

        IvmPlanSignatureFunc func = new IvmPlanSignatureFunc(new VarcharLiteral("0"));
        Expression result = FoldConstantRuleOnFE.PATTERN_MATCH_INSTANCE.visitIvmPlanSignatureFunc(func, ctx);
        Assertions.assertEquals(func, result);
    }

    @Test
    void testRejectsEvaluationWhenCallerHoldsTableLocks() {
        ConnectContext connectContext = new ConnectContext();
        StatementContext stmtCtx = Mockito.mock(StatementContext.class);
        Mockito.when(stmtCtx.hasTableLocks()).thenReturn(true);

        AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                () -> IvmPlanSignEvaluator.evaluate(connectContext, stmtCtx, "mv1"));
        Assertions.assertTrue(ex.getMessage().contains("standalone constant queries without reading tables"));
    }

    @Test
    void testUnsupportedCatalogRejected() {
        ConnectContext connectContext = new ConnectContext();
        AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                () -> IvmPlanSignEvaluator.evaluate(connectContext, "hive_ctl.db1.mv1"));
        Assertions.assertTrue(ex.getMessage().contains("Unsupported catalog 'hive_ctl'"));
    }

    private static ExpressionRewriteContext mockRewriteContext(ConnectContext connectContext) {
        return mockRewriteContext(connectContext, null);
    }

    private static ExpressionRewriteContext mockRewriteContext(ConnectContext connectContext,
            StatementContext stmtCtx) {
        CascadesContext cascadesContext = Mockito.mock(CascadesContext.class);
        Mockito.when(cascadesContext.getConnectContext()).thenReturn(connectContext);
        Mockito.when(cascadesContext.getStatementContext()).thenReturn(stmtCtx);
        return new ExpressionRewriteContext(cascadesContext);
    }
}
