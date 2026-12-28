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
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.VariantField;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.indexpolicy.IndexPolicy;
import org.apache.doris.indexpolicy.IndexPolicyMgr;
import org.apache.doris.indexpolicy.IndexPolicyTypeEnum;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.BitNot;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SearchExpression;
import org.apache.doris.nereids.trees.expressions.SessionVarGuardExpr;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySort;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Concat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Elt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NullIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ShortCircuitIf;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VariantType;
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
    public void testMatchOnIfAndCaseUsesTheAnalyzerOfTheReturnedColumn() {
        OlapTable table = new OlapTable();
        PlanTranslatorContext context = new PlanTranslatorContext();
        List<Index> indexes = new ArrayList<>();
        SlotReference english = matchSlot("english_text", Type.STRING, "english", table, indexes, context);
        SlotReference standard = matchSlot("standard_text", ScalarType.createVarchar(20), "standard", table, indexes,
                context);
        SlotReference unicode = matchSlot("unicode_text", Type.STRING, "unicode", table, indexes, context);
        SlotReference array = matchSlot("array_text", org.apache.doris.catalog.ArrayType.create(
                Type.STRING, true), "none", table, indexes, context);
        SlotReference number = matchSlot("number", Type.INT, null, table, indexes, context);
        Column variant = new Column("v", Type.VARIANT);
        SlotReference path = new SlotReference(StatementScopeIdGenerator.newExprId(), "v", StringType.INSTANCE, true,
                ImmutableList.of(), table, variant, table, variant, List.of("path"));
        context.addExprIdSlotRefPair(path.getExprId(), new SlotRef(Type.STRING, true));
        indexes.add(new Index(100, "idx_v", List.of("v"), IndexType.INVERTED, Map.of("parser", "unicode"), ""));
        table.setIndexes(indexes);
        // An expression computed earlier in the plan has no table.
        SlotReference computed = new SlotReference("computed", StringType.INSTANCE, true);
        context.addExprIdSlotRefPair(computed.getExprId(), new SlotRef(Type.STRING, true));
        NullLiteral none = new NullLiteral(StringType.INSTANCE);
        VarcharLiteral literal = new VarcharLiteral("foo bar");
        Expression noEnglish = new IsNull(english);
        Expression text = new Cast(standard, StringType.INSTANCE);
        ArrayItemReference item = new ArrayItemReference("x", array);

        // The branches return one text column and literals, so that column decides.
        Map<Expression, String> returned = Map.ofEntries(
                Map.entry(english, "english"),
                Map.entry(new If(noEnglish, text, none), "standard"),
                Map.entry(new If(noEnglish, literal, unicode), "unicode"),
                Map.entry(new If(new IsNull(number), text, none), "standard"),
                Map.entry(new If(noEnglish, array, new NullLiteral(array.getDataType())), "none"),
                Map.entry(new CaseWhen(List.of(new WhenClause(noEnglish, none)), text), "standard"),
                Map.entry(new CaseWhen(number, List.of(new WhenClause(new IntegerLiteral(1), text))), "standard"),
                Map.entry(new If(noEnglish, new CaseWhen(List.of(new WhenClause(new IsNull(unicode), text))), none),
                        "standard"),
                Map.entry(new If(noEnglish, new Cast(new If(new IsNull(unicode), standard, standard),
                        StringType.INSTANCE), none), "standard"),
                Map.entry(new SessionVarGuardExpr(new If(noEnglish, text, none), Map.of("enable_decimal256", "true")),
                        "standard"));
        returned.forEach((left, parser) -> Assertions.assertEquals(parser,
                translateMatch(left, null, context).getInvertedIndexParser(), left.toSql()));

        // Any other branch or a second returned column keeps the first column.
        List<Expression> kept = List.of(
                new Concat(english, text),
                new If(noEnglish, text, unicode),
                new If(noEnglish, text, english),
                new If(noEnglish, literal, none),
                new If(noEnglish, computed, unicode),
                new If(noEnglish, new Concat(text, literal), none),
                new If(noEnglish, new NullIf(literal, text), none),
                new If(noEnglish, new Elt(number, text), none),
                new If(noEnglish, new Cast(number, StringType.INSTANCE), text),
                new If(noEnglish, new Cast(array, StringType.INSTANCE), none),
                new If(noEnglish, path, none),
                new ArrayMap(new Lambda(ImmutableList.of("x"), new If(noEnglish, item.toSlot(), none),
                        ImmutableList.of(item))));
        for (Expression left : kept) {
            Assertions.assertEquals("english", translateMatch(left, null, context).getInvertedIndexParser(),
                    left.toSql());
        }

        // The condition was computed earlier, so the first column is unknown. Two returned columns keep the default.
        SlotReference condition = new SlotReference("condition", BooleanType.INSTANCE, true);
        context.addExprIdSlotRefPair(condition.getExprId(), new SlotRef(Type.BOOLEAN, true));
        String noIndex = translateMatch(computed, null, context).getInvertedIndexParser();
        Assertions.assertEquals("standard",
                translateMatch(new If(condition, text, none), null, context).getInvertedIndexParser());
        Assertions.assertNotEquals("standard", noIndex);
        Assertions.assertEquals(noIndex,
                translateMatch(new If(condition, text, english), null, context).getInvertedIndexParser());
    }

    @Test
    public void testNamedAnalyzerOfMatchOnIfPrefersTheFirstColumn() {
        OlapTable table = new OlapTable();
        PlanTranslatorContext context = new PlanTranslatorContext();
        List<Index> indexes = new ArrayList<>();
        SlotReference first = matchSlot("first_text", Type.STRING, "english", table, indexes, context);
        SlotReference text = matchSlot("text", Type.STRING, "standard", table, indexes, context);
        indexes.add(new Index(3, "idx_cased", List.of("text"), IndexType.INVERTED,
                Map.of("parser", "english", "lower_case", "false"), ""));
        table.setIndexes(indexes);
        Expression left = new If(new IsNull(first), text, new NullLiteral(StringType.INSTANCE));

        // Both columns have an english index. The first column keeps its settings.
        Assertions.assertTrue(translateMatch(left, "english", context).getInvertedIndexParserLowercase());
        Assertions.assertFalse(translateMatch(text, "english", context).getInvertedIndexParserLowercase());
        Assertions.assertEquals("standard", translateMatch(left, "standard", context).getInvertedIndexParser());
        Assertions.assertThrows(AnalysisException.class, () -> translateMatch(left, "unicode", context));
        // The first returned column does not have the analyzer, but the second one does.
        SlotReference other = matchSlot("other_text", Type.STRING, "unicode", table, indexes, context);
        table.setIndexes(indexes);
        Assertions.assertEquals("unicode",
                translateMatch(new If(new IsNull(first), text, other), "unicode", context).getInvertedIndexParser());

        // The condition was computed earlier, so the first column is unknown and the settings of text do not apply.
        SlotReference computed = new SlotReference("computed", BooleanType.INSTANCE, true);
        context.addExprIdSlotRefPair(computed.getExprId(), new SlotRef(Type.BOOLEAN, true));
        Assertions.assertTrue(translateMatch(new If(computed, text, new NullLiteral(StringType.INSTANCE)), "english",
                context).getInvertedIndexParserLowercase());
    }

    private static SlotReference matchSlot(String name, Type type, String parser, OlapTable table,
            List<Index> indexes, PlanTranslatorContext context) {
        Column column = new Column(name, type);
        if (parser != null) {
            indexes.add(new Index(indexes.size() + 1, "idx_" + name, List.of(name), IndexType.INVERTED,
                    Map.of("parser", parser), ""));
        }
        SlotReference slot = SlotReference.fromColumn(
                StatementScopeIdGenerator.newExprId(), table, column, ImmutableList.of());
        context.addExprIdSlotRefPair(slot.getExprId(), new SlotRef(type, true));
        return slot;
    }

    private static MatchPredicate translateMatch(Expression left, String analyzer, PlanTranslatorContext context) {
        return Assertions.assertInstanceOf(MatchPredicate.class, ExpressionTranslator.INSTANCE.visitMatch(
                new MatchAny(left, new VarcharLiteral("foo"), analyzer), context));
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
}
