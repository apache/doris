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
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.IndexDef.IndexType;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.MatchPredicate;
import org.apache.doris.analysis.SearchPredicate;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.VariantField;
import org.apache.doris.indexpolicy.IndexPolicy;
import org.apache.doris.indexpolicy.IndexPolicyMgr;
import org.apache.doris.indexpolicy.IndexPolicyTypeEnum;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.trees.expressions.BitNot;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SearchExpression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SearchDslParser;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TPatternType;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class ExpressionTranslatorTest {

    @Test
    public void testTimestampTzIntervalPreservesReturnTypeAndScale() {
        NereidsParser parser = new NereidsParser();
        for (int scale = 0; scale <= TimeStampTzType.MAX_SCALE; scale++) {
            TimeStampTzType type = TimeStampTzType.of(scale);
            for (String unit : new String[] {"YEAR", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND"}) {
                for (String op : new String[] {"+", "-"}) {
                    String sql = "CAST(NULL AS TIMESTAMPTZ(" + scale + ")) " + op + " INTERVAL 1 " + unit;
                    Expression expression = ExpressionAnalyzer.analyzeFunction(null, null, parser.parseExpression(sql));
                    Assertions.assertEquals(type, expression.getDataType(), sql);
                    Expr translated = ExpressionTranslator.translate(expression, new PlanTranslatorContext());
                    Assertions.assertEquals(type.toCatalogDataType(), translated.getType(), sql);
                    Assertions.assertEquals(type.toCatalogDataType().toThrift(),
                            translated.treeToThrift().getNodes().get(0).getType(), sql);
                }
            }
        }
    }

    @Test
    public void testUnaryArithmetic() throws Exception {
        BitNot bitNot = new BitNot(new IntegerLiteral(1));
        ExpressionTranslator translator = ExpressionTranslator.INSTANCE;
        Expr actual = translator.visitUnaryArithmetic(bitNot, null);
        Expr expected = new ArithmeticExpr(Operator.BITNOT,
                new IntLiteral(1, Type.INT), null, Type.INT, NullableMode.DEPEND_ON_ARGUMENT);
        Assertions.assertEquals(actual, expected);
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
                IndexType.INVERTED, ImmutableMap.of("parser", "english"), "");
        Index values = new Index(2, "values", ImmutableList.of("v"),
                IndexType.INVERTED,
                ImmutableMap.of("parser", "unicode", "variant_index_scope", "values", "support_phrase", "false"), "");
        PlanTranslatorContext context = new PlanTranslatorContext();
        context.addExprIdSlotRefPair(root.getExprId(), new SlotRef(Type.VARIANT, true));
        table.setIndexes(ImmutableList.of(path, values));
        for (String analyzer : new String[] {null, "unicode"}) {
            MatchPredicate translated = Assertions.assertInstanceOf(MatchPredicate.class,
                    ExpressionTranslator.INSTANCE.visitMatch(
                            new MatchAny(root, new VarcharLiteral("hello"), analyzer), context));
            TExprNode node = translated.treeToThrift().getNodes().get(0);
            Assertions.assertEquals("unicode", node.getMatchPredicate().getParserType());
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
                50, "IK", IndexPolicyTypeEnum.ANALYZER, ImmutableMap.of("tokenizer", "keyword")));
        policyMgr.replayCreateIndexPolicy(new IndexPolicy(
                51, "Legacy", IndexPolicyTypeEnum.ANALYZER, ImmutableMap.of("tokenizer", "keyword")));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getIndexPolicyMgr()).thenReturn(policyMgr);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            for (Map.Entry<String, String> binding : ImmutableMap.of(
                    "IK", "IK", "ik", "ik", "StAnDaRd", "standard", "LEGACY", "Legacy").entrySet()) {
                SlotReference slot = new SlotReference("content", StringType.INSTANCE, true);
                PlanTranslatorContext context = new PlanTranslatorContext();
                context.addExprIdSlotRefPair(slot.getExprId(), new SlotRef(Type.STRING, true));
                MatchAny match = new MatchAny(slot, new VarcharLiteral("abc def"), binding.getKey());
                MatchPredicate predicate = Assertions.assertInstanceOf(MatchPredicate.class,
                        ExpressionTranslator.INSTANCE.visitMatch(match, context));
                TExprNode node = predicate.treeToThrift().getNodes().get(0);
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
        Assertions.assertTrue(actual.getChild(0).getNullableFromNereids().isPresent()
                && actual.getNullableFromNereids().get());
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
    public void testVariantSearchFallbackAndDirectLookupChooseTheSameIndex() throws Exception {
        List<List<String>> paths = ImmutableList.of(ImmutableList.of("a.b"), ImmutableList.of("a", "b"),
                ImmutableList.of("a%2Eb"), ImmutableList.of("50%"));
        List<String> storagePaths = ImmutableList.of("a%2Eb", "a.b", "a%252Eb", "50%25");
        ArrayList<VariantField> fields = new ArrayList<>();
        List<Index> indexes = new ArrayList<>();
        for (int i = 0; i < storagePaths.size(); ++i) {
            fields.add(new VariantField(storagePaths.get(i), Type.STRING, "", TPatternType.MATCH_NAME));
            indexes.add(new Index(i + 1, "idx_" + i, ImmutableList.of("v"), IndexType.INVERTED,
                    ImmutableMap.of("field_pattern", storagePaths.get(i), "parser", "english"), ""));
        }
        Column column = new Column("v", new org.apache.doris.catalog.VariantType(fields));
        OlapTable table = Mockito.spy(new OlapTable());
        Index values = new Index(100, "values_idx", ImmutableList.of("v"), IndexType.INVERTED,
                ImmutableMap.of("variant_index_scope", "values", "parser", "unicode"), "");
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
            for (SlotReference slot : ImmutableList.of(directSlot, remappedSlot)) {
                SearchExpression search = new SearchExpression("v.a:abc",
                        SearchDslParser.parseDsl("v.a:abc"), ImmutableList.of(slot));
                SearchPredicate predicate = (SearchPredicate) ExpressionTranslator.INSTANCE
                        .visitSearchExpression(search, context);
                java.lang.reflect.Field fieldIndexes = SearchPredicate.class.getDeclaredField("fieldIndexes");
                fieldIndexes.setAccessible(true);
                Assertions.assertSame(indexes.get(i), ((List<?>) fieldIndexes.get(predicate)).get(0));
            }
            Mockito.verify(table).getInvertedIndex(column, paths.get(i));
            Mockito.verify(table, Mockito.times(2)).getInvertedIndexByStoragePath(
                    column, table.toVariantStoragePath(paths.get(i)), null);
        }
    }
}
