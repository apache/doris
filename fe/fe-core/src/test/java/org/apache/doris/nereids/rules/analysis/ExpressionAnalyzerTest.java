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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.BoundStar;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.DereferenceExpression;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsFalse;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.IsTrue;
import org.apache.doris.nereids.trees.expressions.MatchAll;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.MatchPhrase;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class ExpressionAnalyzerTest {

    @Test
    void testVariantMatchInputBoundary() {
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of()),
                null, true, true);
        Column column = new Column("v", Type.VARIANT);
        OlapTable table = new OlapTable();
        table.setIndexes(ImmutableList.of(new Index(1, "values_idx", ImmutableList.of("v"), IndexType.INVERTED,
                Map.of("variant_index_scope", "values", "parser", "english", "support_phrase", "false"), "")));
        SlotReference root = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                column, ImmutableList.of());
        SlotReference noValues = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), new OlapTable(),
                column, ImmutableList.of());
        SlotReference alias = (SlotReference) new Alias(root, "renamed").toSlot();
        SlotReference queryColumn = new SlotReference("query_text", StringType.INSTANCE);
        StringLiteral query = new StringLiteral("hello");
        Expression constantQuery = new Cast(new TinyIntLiteral((byte) 42), StringType.INSTANCE, true);
        for (SlotReference slot : ImmutableList.of(root, alias)) {
            Assertions.assertSame(slot, analyzer.visitMatch(new MatchAny(slot, query), null).child(0));
            Assertions.assertSame(slot, analyzer.visitMatch(new MatchAll(slot, query), null).child(0));
            Assertions.assertEquals(constantQuery,
                    analyzer.visitMatch(new MatchAny(slot, constantQuery), null).child(1));
            AnalysisException nonConstant = Assertions.assertThrows(AnalysisException.class,
                    () -> analyzer.visitMatch(new MatchAny(slot, queryColumn), null));
            Assertions.assertTrue(nonConstant.getMessage().contains("constant query expression"));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> analyzer.visitMatch(new MatchPhrase(slot, query), null));
            Assertions.assertTrue(error.getMessage().contains("supports only MATCH, MATCH_ANY, and MATCH_ALL"));
        }
        for (Expression input : ImmutableList.of(noValues, root.withSubPath(ImmutableList.of("obj")),
                new ElementAt(root, new StringLiteral("obj")),
                new Alias(new ElementAt(root, new StringLiteral("obj")), "o").toSlot(),
                new Alias(root.withSubPath(ImmutableList.of("obj")), "pruned_o").toSlot(),
                new SlotReference("union_output", VariantType.INSTANCE),
                new Cast(root, VariantType.INSTANCE, true))) {
            Expression left = analyzer.visitMatch(new MatchAny(input, query), null).child(0);
            Assertions.assertInstanceOf(Cast.class, left);
            Assertions.assertTrue(left.getDataType().isStringType());
            Assertions.assertEquals(input, left.child(0));
        }
        Cast explicit = new Cast(root, StringType.INSTANCE, true);
        Assertions.assertEquals(explicit, analyzer.visitMatch(new MatchAny(explicit, query), null).child(0));
    }

    @Test
    void testSkipQualifierOccupancyForLocalBindingHit() {
        SlotReference localSlot = new SlotReference(
                new ExprId(1), "c", BigIntType.INSTANCE, true, ImmutableList.of("t"));
        Scope outerScope = new Scope(ImmutableList.of());
        Scope localScope = new Scope(Optional.of(outerScope), ImmutableList.of(localSlot)) {
            @Override
            public Set<List<String>> findRelationQualifiersIgnoreCase(String relationName) {
                throw new AssertionError("Qualifier occupancy should not be evaluated for a binding hit");
            }
        };
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, localScope, null, true, true);

        Assertions.assertEquals(localSlot, analyzer.analyze(new UnboundSlot("t", "c")));
    }

    @Test
    void testOuterRelationProbeDoesNotEvaluateQualifierOccupancy() {
        SlotReference outerSlot = new SlotReference(
                new ExprId(1), "c", BigIntType.INSTANCE, true, ImmutableList.of("t"));
        Scope outerScope = new Scope(ImmutableList.of(outerSlot)) {
            @Override
            public Set<List<String>> findRelationQualifiersIgnoreCase(String relationName) {
                throw new AssertionError("Outer relation probe should only bind slots");
            }
        };
        Scope localScope = new Scope(Optional.of(outerScope), ImmutableList.of());
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, localScope, null, true, true);

        Assertions.assertEquals(outerSlot, analyzer.analyze(new UnboundSlot("t", "c")));
        Assertions.assertEquals(ImmutableList.of(outerSlot), ImmutableList.copyOf(outerScope.getCorrelatedSlots()));
    }

    @Test
    void testKeepQualifierOccupancyLazyInExactBinding() {
        Scope scope = new Scope(ImmutableList.of()) {
            @Override
            public Set<List<String>> findRelationQualifiersIgnoreCase(String relationName) {
                throw new AssertionError("Exact binding should preserve lazy qualifier occupancy");
            }
        };
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, scope, null, true, true);

        ExpressionAnalyzer.SlotBinding binding = Assertions.assertDoesNotThrow(
                () -> analyzer.bindExactSlotsByThisScope(new UnboundSlot("t", "c"), scope, true));
        Assertions.assertTrue(binding.getBoundSlots().isEmpty());
        Assertions.assertThrows(AssertionError.class, binding::isRelationQualifierOccupied);
    }

    @Test
    void testPreProcessUnboundFunctionForThreeArgsDataTimeFunction() {
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of()),
                null, true, true);
        UnboundSlot unboundSlot = new UnboundSlot("YEAR");
        Expression arg1 = new TinyIntLiteral((byte) 1);
        Expression arg2 = new DateTimeV2Literal("2020-01-01");
        for (String functionName : DatetimeFunctionBinder.SUPPORT_FUNCTION_NAMES) {
            UnboundFunction unboundFunction = new UnboundFunction(functionName,
                    ImmutableList.of(unboundSlot, arg1, arg2));
            if (DatetimeFunctionBinder.isDatetimeArithmeticFunction(functionName)) {
                UnboundFunction ret = analyzer.preProcessUnboundFunction(unboundFunction, null);
                Assertions.assertInstanceOf(SlotReference.class, ret.getArgument(0));
                Assertions.assertEquals(arg1, ret.getArgument(1));
                Assertions.assertEquals(arg2, ret.getArgument(2));
            } else {
                Assertions.assertThrowsExactly(AnalysisException.class,
                        () -> analyzer.preProcessUnboundFunction(unboundFunction, null),
                        " Unknown column 'YEAR' in 'table list");
            }

        }
        UnboundFunction unboundFunction = new UnboundFunction("other_function",
                ImmutableList.of(unboundSlot, arg1, arg2));
        Assertions.assertThrowsExactly(AnalysisException.class,
                () -> analyzer.preProcessUnboundFunction(unboundFunction, null),
                " Unknown column 'YEAR' in 'table list");
    }

    @Test
    public void testConstructUnboundFunctionArguments() {
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of()),
                null, true, true);
        BoundStar boundStar1 = new BoundStar(ImmutableList.of(
                new SlotReference(new ExprId(1), "c1", BigIntType.INSTANCE, true, ImmutableList.of()),
                new SlotReference(new ExprId(2), "c2", BigIntType.INSTANCE, true, ImmutableList.of())
        ));
        BoundStar boundStar2 = new BoundStar(ImmutableList.of(
                new SlotReference(new ExprId(3), "c3", BigIntType.INSTANCE, true, ImmutableList.of()),
                new SlotReference(new ExprId(4), "c4", BigIntType.INSTANCE, true, ImmutableList.of())
        ));
        SlotReference slotReference = new SlotReference(new ExprId(5), "c5", BigIntType.INSTANCE, true, ImmutableList.of());
        UnboundFunction unboundFunction = new UnboundFunction("json_object", true,
                ImmutableList.of(boundStar2, slotReference, boundStar1));
        List<Object> result = analyzer.constructUnboundFunctionArguments(unboundFunction);
        List<Object> expectedResult = ImmutableList.of(true,
                new StringLiteral("c3"),
                new SlotReference(new ExprId(3), "c3", BigIntType.INSTANCE, true, ImmutableList.of()),
                new StringLiteral("c4"),
                new SlotReference(new ExprId(4), "c4", BigIntType.INSTANCE, true, ImmutableList.of()),
                new SlotReference(new ExprId(5), "c5", BigIntType.INSTANCE, true, ImmutableList.of()),
                new StringLiteral("c1"),
                new SlotReference(new ExprId(1), "c1", BigIntType.INSTANCE, true, ImmutableList.of()),
                new StringLiteral("c2"),
                new SlotReference(new ExprId(2), "c2", BigIntType.INSTANCE, true, ImmutableList.of())
        );
        Assertions.assertEquals(expectedResult, result);
    }

    @Test
    public void testAnalyzeIsTrueAndIsFalse() {
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of()),
                null, true, true);
        SlotReference slot = new SlotReference(new ExprId(1), "c1", BigIntType.INSTANCE, true, ImmutableList.of());

        Expression isTrue = analyzer.analyze(new IsTrue(slot));
        Assertions.assertInstanceOf(And.class, isTrue);
        Assertions.assertInstanceOf(Cast.class, isTrue.child(0));
        Assertions.assertEquals(BooleanType.INSTANCE, isTrue.child(0).getDataType());
        Assertions.assertInstanceOf(Not.class, isTrue.child(1));
        Assertions.assertInstanceOf(IsNull.class, isTrue.child(1).child(0));

        Expression isFalse = analyzer.analyze(new IsFalse(slot));
        Assertions.assertInstanceOf(And.class, isFalse);
        Assertions.assertInstanceOf(Not.class, isFalse.child(0));
        Assertions.assertInstanceOf(Cast.class, isFalse.child(0).child(0));
        Assertions.assertEquals(BooleanType.INSTANCE, isFalse.child(0).child(0).getDataType());
        Assertions.assertInstanceOf(Not.class, isFalse.child(1));
        Assertions.assertInstanceOf(IsNull.class, isFalse.child(1).child(0));

        Expression isNotTrue = analyzer.analyze(new Not(new IsTrue(slot)));
        Assertions.assertInstanceOf(Not.class, isNotTrue);
        Assertions.assertInstanceOf(And.class, isNotTrue.child(0));

        Expression isNotFalse = analyzer.analyze(new Not(new IsFalse(slot)));
        Assertions.assertInstanceOf(Not.class, isNotFalse);
        Assertions.assertInstanceOf(And.class, isNotFalse.child(0));
    }

    @Test
    public void testStructElementAtCanonicalizesUnicodeSelector() {
        StructType structType = new StructType(ImmutableList.of(
                new StructField("Σ", "Σ", IntegerType.INSTANCE, true, "", false),
                new StructField("ẞ", "ẞ", IntegerType.INSTANCE, true, "", false)));
        SlotReference payload = new SlotReference(
                new ExprId(1), "payload", structType, true, ImmutableList.of());
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of()),
                null, true, true);

        Expression analyzedSigma = analyzer.analyze(new ElementAt(payload, new StringLiteral("Σ")));
        Expression analyzedSharpS = analyzer.analyze(new ElementAt(payload, new StringLiteral("ẞ")));

        Assertions.assertInstanceOf(ElementAt.class, analyzedSigma);
        Assertions.assertInstanceOf(ElementAt.class, analyzedSharpS);
        // The BE receives the ROOT-normalized thrift name and cannot Unicode-fold the displayed spelling.
        Assertions.assertEquals("σ", ((StringLikeLiteral) analyzedSigma.child(1)).getStringValue());
        Assertions.assertEquals("ß", ((StringLikeLiteral) analyzedSharpS.child(1)).getStringValue());
    }

    @Test
    public void testStructElementAtFunctionCanonicalizesUnicodeSelector() {
        StructType structType = new StructType(ImmutableList.of(
                new StructField("Σ", "Σ", IntegerType.INSTANCE, true, "", false)));
        SlotReference payload = new SlotReference(
                new ExprId(1), "payload", structType, true, ImmutableList.of());
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of()),
                null, true, true);

        Expression analyzed = analyzer.analyze(new UnboundFunction("element_at",
                ImmutableList.of(payload, new StringLiteral("Σ"))));

        Assertions.assertInstanceOf(ElementAt.class, analyzed);
        Assertions.assertEquals("σ", ((StringLikeLiteral) analyzed.child(1)).getStringValue());
    }

    @Test
    public void testStructDereferenceCanonicalizesUnicodeSelector() {
        StructType structType = new StructType(ImmutableList.of(
                new StructField("Σ", "Σ", IntegerType.INSTANCE, true, "", false)));
        SlotReference payload = new SlotReference(
                new ExprId(1), "payload", structType, true, ImmutableList.of());
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();
        try {
            CascadesContext cascadesContext = CascadesContext.initTempContext();
            ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of(payload)),
                    cascadesContext, true, true);

            Expression analyzed = analyzer.analyze(new UnboundSlot("payload", "Σ"));

            Assertions.assertInstanceOf(Alias.class, analyzed);
            Assertions.assertInstanceOf(ElementAt.class, analyzed.child(0));
            Assertions.assertEquals("σ", ((StringLikeLiteral) analyzed.child(0).child(1)).getStringValue());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testComputedStructDereferenceCanonicalizesUnicodeSelector() {
        StructType structType = new StructType(ImmutableList.of(
                new StructField("Σ", "Σ", IntegerType.INSTANCE, true, "", false)));
        SlotReference payload = new SlotReference(
                new ExprId(1), "payload", structType, true, ImmutableList.of());
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of()),
                null, true, true);

        Expression analyzed = analyzer.analyze(new DereferenceExpression(
                new Cast(payload, structType), new StringLiteral("Σ")));

        Assertions.assertInstanceOf(ElementAt.class, analyzed);
        Assertions.assertEquals("σ", ((StringLikeLiteral) analyzed.child(1)).getStringValue());
    }

    @Test
    public void testLegacyStructFieldCollisionRejectsAmbiguousSelector() {
        org.apache.doris.catalog.StructType catalogType = new org.apache.doris.catalog.StructType(
                new org.apache.doris.catalog.StructField(
                        "ı", null, org.apache.doris.catalog.Type.INT, "", true, false),
                new org.apache.doris.catalog.StructField(
                        "i", null, org.apache.doris.catalog.Type.BIGINT, "", true, false));
        StructType structType = (StructType) org.apache.doris.nereids.types.DataType.fromCatalogType(catalogType);
        SlotReference payload = new SlotReference(
                new ExprId(1), "payload", structType, true, ImmutableList.of());
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(ImmutableList.of()),
                null, true, true);

        Assertions.assertThrows(AnalysisException.class,
                () -> analyzer.analyze(new ElementAt(payload, new StringLiteral("I"))));
    }

    @Test
    public void testSlotNamesAreToldApartByTheirRootLowerCases() {
        // Σ and ς are equal ignoring case but are different names, so each binds its own slot; σ, the lower case
        // of Σ, binds Σ. A scope of over 500 slots looks names up in a map, a narrower one slot by slot.
        SlotReference sigma = slot(1, "Σ", "t");
        SlotReference finalSigma = slot(2, "ς", "t");
        for (Scope scope : ImmutableList.of(new Scope(ImmutableList.of(sigma, finalSigma)),
                wideScope(sigma, finalSigma))) {
            ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, scope, null, true, true);
            Assertions.assertEquals(sigma, analyzer.analyze(new UnboundSlot("Σ")));
            Assertions.assertEquals(sigma, analyzer.analyze(new UnboundSlot("σ")));
            Assertions.assertEquals(finalSigma, analyzer.analyze(new UnboundSlot("ς")));
            Assertions.assertEquals(finalSigma, analyzer.analyze(new UnboundSlot("t", "ς")));
        }
    }

    @Test
    public void testSlotNameTheSameAsNoSlotStillBindsIgnoringCase() {
        // ı lower-cases to itself, so KIRMIZI is the same as kirmizi only; with no such slot it binds kırmızı
        // ignoring case, as every name did before, and a qualifier skips a slot of the same name elsewhere.
        SlotReference dotless = slot(1, "kırmızı", "t1");
        SlotReference dotted = slot(2, "kirmizi", "t2");
        ExpressionAnalyzer alone = new ExpressionAnalyzer(null, new Scope(ImmutableList.of(dotless)),
                null, true, true);
        Assertions.assertEquals(dotless, alone.analyze(new UnboundSlot("KIRMIZI")));
        ExpressionAnalyzer both = new ExpressionAnalyzer(null, new Scope(ImmutableList.of(dotless, dotted)),
                null, true, true);
        Assertions.assertEquals(dotted, both.analyze(new UnboundSlot("KIRMIZI")));
        Assertions.assertEquals(dotless, both.analyze(new UnboundSlot("t1", "KIRMIZI")));
    }

    @Test
    public void testSlotsOfTheSameNameStayAmbiguous() {
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null,
                new Scope(ImmutableList.of(slot(1, "Σ", "t1"), slot(2, "σ", "t2"))), null, true, true);
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> analyzer.analyze(new UnboundSlot("Σ")));
        Assertions.assertTrue(e.getMessage().contains("is ambiguous"), e.getMessage());
    }

    @Test
    public void testSlotNamesAreToldApartAmongTheSlotsOfOnePrecedence() {
        // A bare name in ORDER BY prefers an output alias to a relation's column (bindExactSlotsByThisScope). ς is
        // equal to Σ ignoring case, so an alias ς keeps that precedence over a column t.Σ, whether t.Σ is in scope
        // or not; names are told apart among the slots of one precedence, such as the aliases Σ and ς.
        SlotReference finalSigmaAlias = alias(1, "ς");
        SlotReference sigma = slot(2, "Σ", "t");
        for (Scope scope : ImmutableList.of(new Scope(ImmutableList.of(finalSigmaAlias, sigma)),
                wideScope(finalSigmaAlias, sigma))) {
            ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, scope, null, true, true);
            Assertions.assertEquals(ImmutableList.of(finalSigmaAlias),
                    analyzer.bindExactSlotsByThisScope(new UnboundSlot("Σ"), scope));
            Assertions.assertEquals(ImmutableList.of(sigma),
                    analyzer.bindExactSlotsByThisScope(new UnboundSlot("t", "Σ"), scope));
        }
        Scope aliasAlone = new Scope(ImmutableList.of(finalSigmaAlias));
        Assertions.assertEquals(ImmutableList.of(finalSigmaAlias),
                new ExpressionAnalyzer(null, aliasAlone, null, true, true)
                        .bindExactSlotsByThisScope(new UnboundSlot("Σ"), aliasAlone));
        SlotReference sigmaAlias = alias(3, "Σ");
        Scope twoAliases = new Scope(ImmutableList.of(finalSigmaAlias, sigmaAlias, slot(4, "σ", "t")));
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, twoAliases, null, true, true);
        Assertions.assertEquals(ImmutableList.of(sigmaAlias),
                analyzer.bindExactSlotsByThisScope(new UnboundSlot("Σ"), twoAliases));
        Assertions.assertEquals(ImmutableList.of(finalSigmaAlias),
                analyzer.bindExactSlotsByThisScope(new UnboundSlot("ς"), twoAliases));
    }

    private static SlotReference slot(int id, String name, String table) {
        return new SlotReference(new ExprId(id), name, IntegerType.INSTANCE, true, ImmutableList.of(table));
    }

    /** An output alias's slot, which has no qualifier. */
    private static SlotReference alias(int id, String name) {
        return new SlotReference(new ExprId(id), name, IntegerType.INSTANCE, true, ImmutableList.of());
    }

    /** A scope with the given slots first, over 500 slots wide. */
    private static Scope wideScope(SlotReference... slots) {
        ImmutableList.Builder<Slot> wide = ImmutableList.builder();
        wide.add(slots);
        for (int i = 0; i < 500; i++) {
            wide.add(slot(1000 + i, "filler_" + i, "t"));
        }
        return new Scope(wide.build());
    }
}
