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

package org.apache.doris.nereids.trees.expressions.functions.combinator;

import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.translator.ExpressionTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.rules.expression.ExpressionNormalizationAndOptimization;
import org.apache.doris.nereids.rules.expression.check.CheckCast;
import org.apache.doris.nereids.rules.expression.rules.ConvertAggStateCast;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.AggregateExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.expressions.functions.agg.BitmapIntersect;
import org.apache.doris.nereids.trees.expressions.functions.agg.PercentileReservoir;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.LimitPhase;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BitmapType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.MoreFieldsThread;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class StateCombinatorTest {
    @BeforeEach
    void setUp() {
        MemoTestUtils.createConnectContext();
    }

    @Test
    void testStoredCodecRoundTripKeepsOriginalState() {
        // A slot is enough to model stored bytes. Check both SQL nullabilities;
        // the state type's nullable aggregate argument is a separate property.
        for (int version : new int[] {19, 20}) {
            AggStateType oldType = new AggStateType("sum", ImmutableList.of(BigIntType.INSTANCE),
                    ImmutableList.of(true), true, version);
            AggStateType newType = oldType.withBeExecVersion(21);
            for (boolean nullable : new boolean[] {false, true}) {
                SlotReference stored = new SlotReference("s", oldType, nullable);
                Cast roundTrip = new Cast(new Cast(stored, newType), oldType);
                Cast converted = ConvertAggStateCast.convert(roundTrip);
                Assertions.assertSame(roundTrip, converted);
                Assertions.assertEquals(nullable, converted.nullable());
                CheckCast.validate(converted);

                // The reverse SUM cast is also valid. Keep each declared codec;
                // the BE can share the same storage column for these casts.
                Cast backward = new Cast(new SlotReference("s", newType, nullable), oldType);
                Cast invalid = new Cast(backward, newType);
                Assertions.assertSame(invalid, ConvertAggStateCast.convert(invalid));
                Assertions.assertSame(backward, CheckCast.validate(backward));
            }
        }
    }

    @Test
    void testStoredCodecBridgeUsesCompatibleSource() {
        AggStateType oldType = new AggStateType("sum", ImmutableList.of(BigIntType.INSTANCE),
                ImmutableList.of(true), true, 19);
        for (boolean nullable : new boolean[] {false, true}) {
            SlotReference stored = new SlotReference("s", oldType, nullable);
            // Keep the intermediate version-21 type and the final version-20 cast.
            // A generic cast must not require knowledge of the producer lineage.
            Cast bridge = new Cast(new Cast(stored, oldType.withBeExecVersion(21)),
                    oldType.withBeExecVersion(20));
            Cast converted = ConvertAggStateCast.convert(bridge);
            Assertions.assertSame(bridge, converted);
            Assertions.assertEquals(oldType.withBeExecVersion(20), converted.getDataType());
            Assertions.assertEquals(nullable, converted.nullable());
            CheckCast.validate(converted);
        }
        // Do not fold these chains or assume that a future codec is compatible.
        for (int[] versions : new int[][] {{20, 21, 19}, {21, 19, 20}, {19, 22, 20}}) {
            SlotReference stored = new SlotReference("s", oldType.withBeExecVersion(versions[0]), true);
            Cast bridge = new Cast(new Cast(stored, oldType.withBeExecVersion(versions[1])),
                    oldType.withBeExecVersion(versions[2]));
            Assertions.assertSame(bridge, ConvertAggStateCast.convert(bridge));
        }
    }

    @Test
    void testCodecCastBelowLimitKeepsOtherConsumers() {
        int version = Config.be_exec_version;
        try {
            ConnectContext context = MemoTestUtils.createConnectContext();
            Config.be_exec_version = 21;
            // One literal row is enough to construct the plan. No table is needed.
            Alias value = new Alias(new NullLiteral(BigIntType.INSTANCE), "v");
            LogicalOneRowRelation input = new LogicalOneRowRelation(
                    StatementScopeIdGenerator.newRelationId(), ImmutableList.of(value));
            StateCombinator state = StateCombinator.create(new Sum(value.toSlot()));
            Alias original = new Alias(state, "new_state");
            AggStateType oldType = ((AggStateType) state.getDataType()).withBeExecVersion(19);
            LogicalProject<?> producer = new LogicalProject<>(ImmutableList.of(original), input);
            LogicalLimit<?> limit = new LogicalLimit<>(1, 0, LimitPhase.ORIGIN, producer);
            // Keep one v21 consumer and two v19 casts above LIMIT. The input plan
            // needs no extra output and the producer runs once for each input row.
            LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(original.toSlot(),
                    new Alias(new Cast(original.toSlot(), oldType), "old_state"),
                    new Alias(new Cast(original.toSlot(), oldType), "old_again")), limit);
            LogicalProject<?> rewritten = (LogicalProject<?>) PlanChecker.from(context, project)
                    .applyTopDown(ExpressionNormalizationAndOptimization.FULL_RULE_INSTANCE).getPlan();
            Assertions.assertEquals(original.toSlot(), rewritten.getProjects().get(0));
            Assertions.assertEquals(oldType, rewritten.getProjects().get(1).getDataType());
            Assertions.assertEquals(rewritten.getProjects().get(1).child(0), rewritten.getProjects().get(2).child(0));
            LogicalLimit<?> newLimit = (LogicalLimit<?>) rewritten.child();
            Assertions.assertEquals(1, newLimit.getLimit());
            Assertions.assertEquals(0, newLimit.getOffset());
            LogicalProject<?> newProducer = (LogicalProject<?>) newLimit.child();
            Assertions.assertEquals(1, newProducer.getProjects().size());
            Assertions.assertEquals(original, newProducer.getProjects().get(0));
            // A second expression pass must keep the same plan and producer.
            Assertions.assertEquals(rewritten, PlanChecker.from(context, rewritten)
                    .applyTopDown(ExpressionNormalizationAndOptimization.FULL_RULE_INSTANCE).getPlan());
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testConstantFoldingPreservesStateLayout() {
        StateCombinator state = StateCombinator.create(new PercentileReservoir(
                new Cast(new VarcharLiteral("7"), DoubleType.INSTANCE), new DoubleLiteral(0.25)));
        AggStateType analyzedType = (AggStateType) state.getDataType();
        Assertions.assertEquals(ImmutableList.of(true, false), analyzedType.getSubTypeNullables());

        StateCombinator folded = (StateCombinator) MoreFieldsThread.keepFunctionSignature(
                () -> FoldConstantRuleOnFE.evaluateWithoutContext(state));
        Assertions.assertEquals(new DoubleLiteral(7), folded.child(0));
        Assertions.assertFalse(folded.child(0).nullable());
        Assertions.assertEquals(analyzedType, folded.getDataType());

        FunctionCallExpr translated = (FunctionCallExpr) ExpressionTranslator.translate(
                folded, new PlanTranslatorContext());
        Assertions.assertEquals(analyzedType.toCatalogDataType(), translated.getFn().getReturnType());
    }

    @Test
    void testCombineConstantFoldingPreservesInputLayout() {
        PercentileReservoir nested = new PercentileReservoir(
                new Cast(new VarcharLiteral("7"), DoubleType.INSTANCE), new DoubleLiteral(0.25));
        CombineCombinator combine = new CombineCombinator(nested.children(), nested);
        AggStateType analyzedType = (AggStateType) combine.getDataType();
        CombineCombinator folded = (CombineCombinator) MoreFieldsThread.keepFunctionSignature(
                () -> FoldConstantRuleOnFE.evaluateWithoutContext(combine));
        Assertions.assertFalse(folded.child(0).nullable());
        Assertions.assertEquals(new DoubleLiteral(7), folded.child(0));
        Assertions.assertEquals(analyzedType, folded.getDataType());
        Assertions.assertEquals(folded, MoreFieldsThread.keepFunctionSignature(
                () -> folded.withDistinctAndChildren(false, folded.children())));
        FunctionCallExpr translated = (FunctionCallExpr) ExpressionTranslator.translate(
                new AggregateExpression(folded, AggregateParam.LOCAL_RESULT), new PlanTranslatorContext());
        Assertions.assertEquals(analyzedType.toCatalogDataType(), translated.getFn().getReturnType());
        Assertions.assertTrue(translated.getChild(0).isNullable());
    }

    @Test
    void testAnalysisCanRecomputeStateType() {
        StateCombinator state = StateCombinator.create(new PercentileReservoir(
                new Cast(new VarcharLiteral("7"), DoubleType.INSTANCE), new DoubleLiteral(0.25)));
        state.getSignature();
        StateCombinator rebound = MoreFieldsThread.keepFunctionSignature(false,
                () -> state.withChildren(ImmutableList.of(new DoubleLiteral(7), new DoubleLiteral(0.25))));
        Assertions.assertEquals(ImmutableList.of(false, false),
                ((AggStateType) rebound.getDataType()).getSubTypeNullables());
    }

    @Test
    void testStateLayoutsHaveDistinctExpressionIdentity() {
        PercentileReservoir nullable = new PercentileReservoir(
                new Cast(new VarcharLiteral("7"), DoubleType.INSTANCE), new DoubleLiteral(0.25));
        PercentileReservoir nonnullable = new PercentileReservoir(new DoubleLiteral(7), new DoubleLiteral(0.25));
        for (boolean combine : ImmutableList.of(false, true)) {
            Expression beforeFold = combine ? new CombineCombinator(nullable.children(), nullable)
                    : StateCombinator.create(nullable);
            Expression direct = combine ? new CombineCombinator(nonnullable.children(), nonnullable)
                    : StateCombinator.create(nonnullable);
            Expression folded = MoreFieldsThread.keepFunctionSignature(
                    () -> FoldConstantRuleOnFE.evaluateWithoutContext(beforeFold));
            Assertions.assertEquals(direct.children(), folded.children());
            Assertions.assertNotEquals(direct.getDataType(), folded.getDataType());
            Assertions.assertNotEquals(direct, folded);
            Assertions.assertEquals(2, ImmutableSet.of(direct, folded).size());
            Assertions.assertEquals(folded, MoreFieldsThread.keepFunctionSignature(
                    () -> folded.withChildren(folded.children())));
        }
    }

    @Test
    void testExplicitStateCastAfterConstantFolding() {
        PlanChecker.from(MemoTestUtils.createConnectContext())
                .analyze("select cast(percentile_reservoir_state(cast('7' as double), 0.25) "
                        + "as agg_state<percentile_reservoir(double not null, double not null)>)")
                .rewrite();
    }

    @Test
    void testExplicitStateCastRebindsCustomSignature() {
        for (String nullable : ImmutableList.of("null", "not null")) {
            PlanChecker.from(MemoTestUtils.createConnectContext())
                    .analyze("select cast(max_state(null) as agg_state<max(int " + nullable + ")>)")
                    .rewrite();
        }
    }

    @Test
    void testStateCastUsesTargetCodecVersion() {
        int savedVersion = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            // One NULL input is enough to distinguish the Bitmap codecs: version 21
            // can write a no-input marker that the version 19 writer must not emit.
            for (StateCombinator state : ImmutableList.of(
                    StateCombinator.create(new BitmapIntersect(new NullLiteral(BitmapType.INSTANCE))),
                    StateCombinator.create(new Sum(new NullLiteral(BigIntType.INSTANCE))))) {
                AggStateType source = (AggStateType) state.getDataType();
                org.apache.doris.catalog.AggStateType catalog =
                        (org.apache.doris.catalog.AggStateType) source.toCatalogDataType();
                AggStateType target = new AggStateType(source.getFunctionName(), source.getSubTypes(),
                        source.getSubTypeNullables(), catalog.getResultIsNullable(), source.getResultType(), 19);
                Expression coerced = TypeCoercionUtils.castIfNotSameType(state, target);
                Assertions.assertInstanceOf(Cast.class, coerced);
                Cast converted = MoreFieldsThread.keepFunctionSignature(
                        () -> ConvertAggStateCast.convert((Cast) coerced));
                Assertions.assertEquals(target, converted.getDataType());
                Assertions.assertSame(state, converted.child());
                // The producer retains its original signature. The outer CAST owns
                // the target codec and does not replace the producer's version.
                for (boolean keepSignature : ImmutableList.of(false, true)) {
                    Expression rewritten = MoreFieldsThread.keepFunctionSignature(keepSignature,
                            () -> converted.child().withChildren(converted.child().children()));
                    Assertions.assertEquals(source, rewritten.getDataType());
                    FunctionCallExpr translated = (FunctionCallExpr) ExpressionTranslator.translate(
                            rewritten, new PlanTranslatorContext());
                    Assertions.assertEquals(21, ((org.apache.doris.catalog.AggStateType)
                            translated.getFn().getReturnType()).getBeExecVersion());
                    Assertions.assertEquals(state, rewritten);
                    Assertions.assertEquals(1, ImmutableSet.of(state, rewritten).size());
                }
            }
        } finally {
            Config.be_exec_version = savedVersion;
        }
    }

    @Test
    void testRawStateCanWriteSupportedPre19Codec() {
        // One typed NULL keeps the exact SUM(BIGINT NULL) signature. Only the
        // codec changes. Both raw and stored values retain their output CAST.
        StateCombinator state = StateCombinator.create(new Sum(new NullLiteral(BigIntType.INSTANCE)));
        AggStateType target = ((AggStateType) state.getDataType()).withBeExecVersion(8);
        Cast converted = ConvertAggStateCast.convert(new Cast(state, target));
        Assertions.assertSame(state, converted.child());
        Assertions.assertDoesNotThrow(() -> CheckCast.validate(converted));
        SlotReference stored = new SlotReference("s", state.getDataType(), false);
        Cast storedCast = ConvertAggStateCast.convert(new Cast(stored, target));
        Assertions.assertSame(stored, storedCast.child());
        Assertions.assertDoesNotThrow(() -> CheckCast.validate(storedCast));

        // A signature change still requires raw input rebuilding. It cannot
        // reinterpret a stored nullable-input SUM as a nonnullable-input SUM.
        AggStateType differentSignature = new AggStateType("sum", target.getSubTypes(),
                ImmutableList.of(false), true, target.getResultType(), 8);
        Cast rebuilt = ConvertAggStateCast.convert(new Cast(state, differentSignature));
        Assertions.assertEquals(differentSignature, rebuilt.child().getDataType());
        Assertions.assertDoesNotThrow(() -> CheckCast.validate(rebuilt));
        Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                () -> CheckCast.validate(new Cast(stored, differentSignature)));
    }

    @Test
    void testNewStateUsesPinnedStatementVersion() {
        int savedVersion = Config.be_exec_version;
        ConnectContext context = ConnectContext.get();
        StatementContext savedStatement = context.getStatementContext();
        try {
            for (int pinned : new int[] {20, 21}) {
                // Change Config after pinning. This gives a fixed schedule for the
                // configuration race without threads or timing assumptions.
                StatementContext statement = new StatementContext();
                statement.initializeBeExecVersion(pinned);
                context.setStatementContext(statement);
                Config.be_exec_version = pinned == 21 ? 20 : 21;
                BitmapIntersect nested = new BitmapIntersect(new NullLiteral(BitmapType.INSTANCE));
                for (Expression producer : ImmutableList.of(StateCombinator.create(nested),
                        new CombineCombinator(nested.children(), nested))) {
                    AggStateType type = (AggStateType) producer.getDataType();
                    Assertions.assertEquals(pinned, type.getBeExecVersion());
                    Assertions.assertEquals(pinned, ((org.apache.doris.catalog.AggStateType)
                            type.toCatalogDataType()).getBeExecVersion());
                    Assertions.assertEquals(type, producer.withChildren(producer.children()).getDataType());
                    // Reconstructed storage types keep their explicit codec.
                    Assertions.assertEquals(19, type.withBeExecVersion(19).getBeExecVersion());
                }
            }
        } finally {
            context.setStatementContext(savedStatement);
            Config.be_exec_version = savedVersion;
        }
    }

    @Test
    void testUnionPreservesOuterSqlNullability() {
        // The nested Bitmap is NOT NULL. Only the state expression can be SQL NULL.
        // An all-NULL UNION must return SQL NULL instead of a real empty Bitmap.
        BitmapIntersect nested = new BitmapIntersect(new SlotReference("b", BitmapType.INSTANCE, false));
        AggStateType type = (AggStateType) StateCombinator.create(nested).getDataType();
        for (boolean nullable : new boolean[] {false, true}) {
            SlotReference input = new SlotReference("s", type, nullable);
            UnionCombinator union = new UnionCombinator(ImmutableList.of(input), nested);
            Assertions.assertEquals(nullable, union.nullable());
            Assertions.assertEquals(type, union.getDataType());
            SlotReference replacement = input.withNullable(!nullable);
            Assertions.assertEquals(!nullable, union.withChildren(ImmutableList.of(replacement)).nullable());
        }
    }

    @Test
    void testExplicitStateCastUpdatesStateLayout() {
        for (boolean nullable : ImmutableList.of(false, true)) {
            Expression argument = nullable ? new DoubleLiteral(7)
                    : new Cast(new VarcharLiteral("7"), DoubleType.INSTANCE);
            StateCombinator state = StateCombinator.create(
                    new PercentileReservoir(argument, new DoubleLiteral(0.25)));
            AggStateType target = new AggStateType("percentile_reservoir",
                    ImmutableList.of(DoubleType.INSTANCE, DoubleType.INSTANCE),
                    ImmutableList.of(nullable, false), true, DoubleType.INSTANCE);
            Assertions.assertNotEquals(target, state.getDataType());

            Cast converted = (Cast) MoreFieldsThread.keepFunctionSignature(
                    () -> ConvertAggStateCast.convert(new Cast(state, target)));
            Assertions.assertEquals(nullable, converted.child().child(0).nullable());
            Assertions.assertEquals(target, converted.child().getDataType());
            FunctionCallExpr translated = (FunctionCallExpr) ExpressionTranslator.translate(
                    converted.child(), new PlanTranslatorContext());
            Assertions.assertEquals(target.toCatalogDataType(), translated.getFn().getReturnType());
        }
    }
}
