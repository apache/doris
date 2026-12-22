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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.analysis.ArithmeticExpr;
import org.apache.doris.analysis.ArithmeticExpr.Operator;
import org.apache.doris.analysis.ColumnRefExpr;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToThriftVisitor;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.MatchPredicate;
import org.apache.doris.analysis.SearchDslParser;
import org.apache.doris.analysis.SearchPredicate;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PatternType;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.VariantField;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.indexpolicy.IndexPolicy;
import org.apache.doris.indexpolicy.IndexPolicyMgr;
import org.apache.doris.indexpolicy.IndexPolicyTypeEnum;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.ExpressionNormalization;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.BitNot;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SearchExpression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySort;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ShortCircuitIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Substring;
import org.apache.doris.nereids.trees.expressions.functions.scalar.TypeOf;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class ExpressionTranslatorTest {

    @Test
    public void testUnaryArithmetic() throws Exception {
        BitNot bitNot = new BitNot(new IntegerLiteral(1));
        ExpressionTranslator translator = ExpressionTranslator.INSTANCE;
        Expr actual = translator.visitUnaryArithmetic(bitNot, null);
        Expr expected = new ArithmeticExpr(Operator.BITNOT,
                new IntLiteral(1, Type.INT), null, Type.INT, NullableMode.DEPEND_ON_ARGUMENT, false);
        Assertions.assertEquals(expected, actual);
    }

    @Test
    public void testMatch() {
        MatchAny matchAny = new MatchAny(new VarcharLiteral("collections"), new NullLiteral());
        ExpressionTranslator translator = ExpressionTranslator.INSTANCE;
        Assertions.assertThrows(AnalysisException.class, () -> translator.visitMatch(matchAny, null));
    }

    @Test
    public void testVariantRootMatchBindsOnlyValuesIndex() {
        OlapTable table = new OlapTable();
        Column column = new Column("v", Type.VARIANT);
        SlotReference root = SlotReference.fromColumn(
                StatementScopeIdGenerator.newExprId(),
                table, column, ImmutableList.of());
        Index path = new Index(1, "path", ImmutableList.of("v"),
                IndexType.INVERTED, Map.of("parser", "english"), "");
        Index values = new Index(2, "values", ImmutableList.of("v"),
                IndexType.INVERTED,
                Map.of("parser", "unicode", "variant_index_scope", "values", "support_phrase", "false"), "");
        PlanTranslatorContext context = new PlanTranslatorContext();
        context.addExprIdSlotRefPair(root.getExprId(), new SlotRef(Type.VARIANT, true));
        table.setIndexes(ImmutableList.of(path, values));
        for (String analyzer : new String[] {null, "unicode"}) {
            MatchPredicate translated = Assertions.assertInstanceOf(MatchPredicate.class,
                    ExpressionTranslator.INSTANCE.visitMatch(
                            new MatchAny(root, new VarcharLiteral("hello"), analyzer), context));
            Assertions.assertEquals("unicode", translated.getInvertedIndexParser());
        }
        AnalysisException mismatch = Assertions.assertThrows(AnalysisException.class,
                () -> ExpressionTranslator.INSTANCE.visitMatch(
                        new MatchAny(root, new VarcharLiteral("hello"), "english"), context));
        Assertions.assertTrue(mismatch.getMessage().contains("values index matching its analyzer"));
        table.setIndexes(ImmutableList.of(path));
        AnalysisException missing = Assertions.assertThrows(AnalysisException.class,
                () -> ExpressionTranslator.INSTANCE.visitMatch(
                        new MatchAny(root, new VarcharLiteral("hello")), context));
        Assertions.assertTrue(missing.getMessage().contains("values index"));
    }

    @Test
    public void testMatchTranslationPreservesResolvedPolicyNames() {
        IndexPolicyMgr policyMgr = new IndexPolicyMgr();
        policyMgr.replayCreateIndexPolicy(new IndexPolicy(
                50, "IK", IndexPolicyTypeEnum.ANALYZER, Map.of("tokenizer", "keyword")));
        policyMgr.replayCreateIndexPolicy(new IndexPolicy(
                51, "Legacy", IndexPolicyTypeEnum.ANALYZER, Map.of("tokenizer", "keyword")));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getIndexPolicyMgr()).thenReturn(policyMgr);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            for (Map.Entry<String, String> binding : Map.of(
                    "IK", "IK", "ik", "ik", "StAnDaRd", "standard", "LEGACY", "Legacy").entrySet()) {
                SlotReference slot = new SlotReference("content", StringType.INSTANCE, true);
                PlanTranslatorContext context = new PlanTranslatorContext();
                context.addExprIdSlotRefPair(slot.getExprId(), new SlotRef(Type.STRING, true));
                MatchAny match = new MatchAny(slot, new VarcharLiteral("abc def"), binding.getKey());
                MatchPredicate predicate = Assertions.assertInstanceOf(MatchPredicate.class,
                        ExpressionTranslator.INSTANCE.visitMatch(match, context));
                TExprNode node = new TExprNode();
                ExprToThriftVisitor.INSTANCE.visitMatchPredicate(predicate, node);
                Assertions.assertEquals(binding.getValue(), node.getMatchPredicate().getAnalyzerName());
            }
        }
    }

    @Test void testFlattenAndOrNullable() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, true);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, false);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE, false);
        Or or = new Or(ImmutableList.of(a, b, c));
        ExpressionTranslator translator = ExpressionTranslator.INSTANCE;
        PlanTranslatorContext context = new PlanTranslatorContext();

        context.addExprIdSlotRefPair(a.getExprId(), new SlotRef(Type.VARCHAR, true));
        context.addExprIdSlotRefPair(b.getExprId(), new SlotRef(Type.VARCHAR, false));
        context.addExprIdSlotRefPair(c.getExprId(), new SlotRef(Type.VARCHAR, false));

        Expr actual = translator.visitOr(or, context);
        Assertions.assertTrue(actual.isNullable());
    }

    @Test
    void testRequiredShortCircuitEvaluationSurvivesTranslation() {
        ShortCircuitIf expression = new ShortCircuitIf(
                BooleanLiteral.TRUE, new IntegerLiteral(1), new IntegerLiteral(2));

        FunctionCallExpr translated = (FunctionCallExpr) ExpressionTranslator.translate(
                expression, new PlanTranslatorContext());
        TExprNode thriftNode = ExprToThriftVisitor.treeToThrift(translated).getNodes().get(0);

        Assertions.assertTrue(translated.isShortCircuitEvaluation());
        Assertions.assertTrue(thriftNode.isSetShortCircuitEvaluation());
        Assertions.assertTrue(thriftNode.isShortCircuitEvaluation());
    }

    @Test
    public void testVariantIndexLookupUsesLogicalKeysForMatchAndSearch() {
        for (boolean escaped : new boolean[] {false, true}) {
            VariantType type = new VariantType(ImmutableList.of(), 0, false, 10000, 1,
                    false, 0, 64, false, TVariantSerializeType.V1);
            Column column = new Column("v", type.toCatalogDataType());
            OlapTable table = Mockito.mock(OlapTable.class);
            Mockito.when(table.getVariantEscapeDotsInKeys()).thenReturn(escaped);
            List<String> logical = ImmutableList.of("a.b", "50%");
            SlotReference seed = new SlotReference("v", StringType.INSTANCE, true);
            SlotReference slot = new SlotReference(seed.getExprId(), "v", StringType.INSTANCE, true,
                    ImmutableList.of(), table, column, table, column, logical);
            PlanTranslatorContext context = new PlanTranslatorContext();
            context.addExprIdSlotRefPair(slot.getExprId(), new SlotRef(Type.STRING, true));
            Assertions.assertNotNull(ExpressionTranslator.INSTANCE.visitMatch(
                    new MatchAny(slot, new VarcharLiteral("abc")), context));
            Mockito.verify(table).getInvertedIndex(column, logical, null);
            SearchExpression search = new SearchExpression("v.a%2Eb:abc",
                    SearchDslParser.parseDsl("v.a%2Eb:abc"), ImmutableList.of(slot));
            Assertions.assertNotNull(ExpressionTranslator.INSTANCE.visitSearchExpression(search, context));
            Mockito.verify(table).getInvertedIndex(column, logical);
        }
    }

    @Test
    public void testVariantSearchFallbackAndDirectLookupChooseTheSameIndex() {
        List<List<String>> paths = List.of(List.of("a.b"), List.of("a", "b"),
                List.of("a%2Eb"), List.of("50%"));
        List<String> storagePaths = List.of("a%2Eb", "a.b", "a%252Eb", "50%25");
        ArrayList<VariantField> fields = new ArrayList<>();
        List<Index> indexes = new ArrayList<>();
        for (int i = 0; i < storagePaths.size(); ++i) {
            fields.add(new VariantField(storagePaths.get(i), Type.STRING, "", PatternType.MATCH_NAME));
            indexes.add(new Index(i + 1, "idx_" + i, List.of("v"), IndexType.INVERTED,
                    Map.of("field_pattern", storagePaths.get(i), "parser", "english"), ""));
        }
        Column column = new Column("v", new org.apache.doris.catalog.VariantType(fields));
        OlapTable table = Mockito.spy(new OlapTable());
        Index values = new Index(100, "values_idx", List.of("v"), IndexType.INVERTED,
                Map.of("variant_index_scope", "values", "parser", "unicode"), "");
        List<Index> allIndexes = new ArrayList<>(indexes);
        allIndexes.add(0, values);
        table.setIndexes(allIndexes);
        table.setVariantEscapeDotsInKeys(true);
        for (int i = 0; i < paths.size(); ++i) {
            PlanTranslatorContext context = new PlanTranslatorContext();
            TupleDescriptor tuple = context.generateTupleDesc();
            tuple.setTable(table);
            SlotReference seed = new SlotReference("v", StringType.INSTANCE, true);
            SlotReference directSlot = new SlotReference(seed.getExprId(), "v", StringType.INSTANCE, true,
                    ImmutableList.of(), table, column, table, column, paths.get(i));
            SlotDescriptor descriptor = context.createSlotDesc(tuple, directSlot);
            // CTE/projection remapping can lose original metadata while its translated slot still has it.
            SlotReference remappedSlot = new SlotReference("v", StringType.INSTANCE, true);
            context.addExprIdSlotRefPair(remappedSlot.getExprId(), new SlotRef(descriptor));
            for (SlotReference slot : List.of(directSlot, remappedSlot)) {
                SearchExpression search = new SearchExpression("v.a:abc",
                        SearchDslParser.parseDsl("v.a:abc"), List.of(slot));
                SearchPredicate predicate = (SearchPredicate) ExpressionTranslator.INSTANCE
                        .visitSearchExpression(search, context);
                Assertions.assertSame(indexes.get(i), predicate.getFieldIndexes().get(0));
            }
            Mockito.verify(table).getInvertedIndex(column, paths.get(i));
            Mockito.verify(table, Mockito.times(2)).getInvertedIndexByStoragePath(
                    column, table.toVariantStoragePath(paths.get(i)), null);
        }
    }

    @Test
    public void testArraySortKeepsComparatorArgumentNames() {
        SlotReference arr = new SlotReference("arr", ArrayType.of(IntegerType.INSTANCE), false);
        ArrayItemReference x = new ArrayItemReference("x", arr);
        ArrayItemReference y = new ArrayItemReference("y", arr);
        Lambda lambda = new Lambda(ImmutableList.of("x", "y"), new IntegerLiteral(0), ImmutableList.of(x, y));
        ArraySort arraySort = new ArraySort(lambda);

        PlanTranslatorContext context = new PlanTranslatorContext();
        context.addExprIdSlotRefPair(arr.getExprId(),
                new SlotRef(org.apache.doris.catalog.ArrayType.create(Type.INT, true), false));

        ExpressionTranslator.INSTANCE.visitArraySort(arraySort, context);

        ColumnRefExpr first = context.findColumnRef(x.getExprId());
        ColumnRefExpr second = context.findColumnRef(y.getExprId());
        Assertions.assertEquals("x", first.getName());
        Assertions.assertEquals(0, first.getColumnId());
        Assertions.assertEquals("y", second.getName());
        Assertions.assertEquals(1, second.getColumnId());
    }

    @Test
    void testTypeOfUnderShortCircuitIsLoweredBeforeBeTranslation() {
        SlotReference guard = new SlotReference("guard", BooleanType.INSTANCE, true);
        SlotReference value = new SlotReference("value", VarcharType.createVarcharType(10), true);
        ShortCircuitIf guardedTypeOf = new ShortCircuitIf(
                guard, new TypeOf(value), new StringLiteral("fallback"));
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(
                MemoTestUtils.createCascadesContext("select 1"));

        ShortCircuitIf normalized = (ShortCircuitIf) new ExpressionNormalization()
                .rewrite(guardedTypeOf, rewriteContext);
        Assertions.assertInstanceOf(TypeOf.class, normalized.child(1));

        PlanTranslatorContext translatorContext = new PlanTranslatorContext();
        translatorContext.addExprIdSlotRefPair(guard.getExprId(), new SlotRef(Type.BOOLEAN, true));
        FunctionCallExpr translated = (FunctionCallExpr) ExpressionTranslator.translate(normalized, translatorContext);
        Assertions.assertTrue(translated.isShortCircuitEvaluation());
        Assertions.assertInstanceOf(org.apache.doris.analysis.StringLiteral.class, translated.getChild(1));
        Assertions.assertEquals("varchar(10)",
                ((org.apache.doris.analysis.StringLiteral) translated.getChild(1)).getValue());

        List<TExprNode> thriftNodes = ExprToThriftVisitor.treeToThrift(translated).getNodes();
        TExprNode thriftNode = thriftNodes.get(0);
        Assertions.assertTrue(thriftNode.isShortCircuitEvaluation());
        Assertions.assertTrue(thriftNodes.stream().anyMatch(node -> node.isSetStringLiteral()
                && node.getStringLiteral().getValue().equals("varchar(10)")));
        Assertions.assertFalse(thriftNodes.stream().anyMatch(node -> node.isSetFn()
                && node.getFn().getName().getFunctionName().equalsIgnoreCase("typeof")));

        Substring wideSubstring = new Substring(
                new VarcharLiteral("abc"), new IntegerLiteral(1), new IntegerLiteral(40000));
        ShortCircuitIf guardedWideTypeOf = new ShortCircuitIf(
                guard, new TypeOf(wideSubstring), new StringLiteral("fallback"));
        ShortCircuitIf normalizedWide = (ShortCircuitIf) new ExpressionNormalization()
                .rewrite(guardedWideTypeOf, rewriteContext);
        Assertions.assertInstanceOf(TypeOf.class, normalizedWide.child(1));
        FunctionCallExpr translatedWide = (FunctionCallExpr) ExpressionTranslator.translate(
                normalizedWide, translatorContext);
        Assertions.assertEquals("varchar(40000)",
                ((org.apache.doris.analysis.StringLiteral) translatedWide.getChild(1)).getValue());

        ShortCircuitIf unwrappedWide = new ShortCircuitIf(
                BooleanLiteral.TRUE, new TypeOf(wideSubstring), new StringLiteral("fallback"));
        Assertions.assertEquals(new StringLiteral("varchar(40000)"),
                new ExpressionNormalization().rewrite(unwrappedWide, rewriteContext));
    }

    @Test
    void testNestedTypeOfMatchesGuardedTranslation() {
        SlotReference guard = new SlotReference("guard", BooleanType.INSTANCE, true);
        SlotReference value = new SlotReference("value", VarcharType.createVarcharType(10), true);
        TypeOf nestedTypeOf = new TypeOf(new TypeOf(value));
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(
                MemoTestUtils.createCascadesContext("select 1"));
        org.apache.doris.nereids.trees.expressions.Expression normalized = new ExpressionNormalization()
                .rewrite(nestedTypeOf, rewriteContext);
        Assertions.assertEquals(new StringLiteral("varchar"), normalized);

        PlanTranslatorContext translatorContext = new PlanTranslatorContext();
        translatorContext.addExprIdSlotRefPair(guard.getExprId(), new SlotRef(Type.BOOLEAN, true));
        FunctionCallExpr guarded = (FunctionCallExpr) ExpressionTranslator.translate(
                new ShortCircuitIf(guard, nestedTypeOf, new StringLiteral("fallback")), translatorContext);
        Assertions.assertEquals(ExpressionTranslator.translate(normalized, translatorContext), guarded.getChild(1));
    }
}
