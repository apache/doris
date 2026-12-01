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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.common.Config;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.rules.expression.ExpressionNormalizationAndOptimization;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.MarkJoinSlotReference;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.trees.expressions.functions.generator.Explode;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeSplit;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Random;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply.SubQueryType;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

class PushDownAggStateCastTest {
    @Test
    void testApplyKeepsSubqueryAndCodecConsumers() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            for (boolean combine : new boolean[] {false, true}) {
                // PlanChecker starts a new statement ID sequence for each run.
                // Keep fixture IDs separate from aliases created by the rewrite.
                Alias key = new Alias(new ExprId(10000), new IntegerLiteral(1), "k");
                Alias value = new Alias(new ExprId(10001), new Nullable(new IntegerLiteral(2)), "v");
                LogicalOneRowRelation row = new LogicalOneRowRelation(
                        StatementScopeIdGenerator.newRelationId(), ImmutableList.of(key, value));
                Alias state = new Alias(new ExprId(10002), combine
                        ? new CombineCombinator(ImmutableList.of(value.toSlot()), new Avg(value.toSlot()))
                        : new StateCombinator(ImmutableList.of(value.toSlot()), new Avg(value.toSlot())), "s");
                Plan producer = combine
                        ? new LogicalAggregate<>(ImmutableList.of(key.toSlot()),
                                ImmutableList.of(key.toSlot(), state), row)
                        : new LogicalProject<>(ImmutableList.of(key.toSlot(), state), row);
                Alias threshold = new Alias(new ExprId(10003), new IntegerLiteral(3), "d");
                LogicalOneRowRelation right = new LogicalOneRowRelation(
                        StatementScopeIdGenerator.newRelationId(), ImmutableList.of(threshold));
                AggStateType type = (AggStateType) state.getDataType();
                for (SubQueryType subqueryType : SubQueryType.values()) {
                    for (boolean correlated : new boolean[] {false, true}) {
                        boolean scalar = subqueryType == SubQueryType.SCALAR_SUBQUERY;
                        boolean in = subqueryType == SubQueryType.IN_SUBQUERY;
                        LogicalApply<?, ?> apply = new LogicalApply<>(
                                correlated ? ImmutableList.of(key.toSlot()) : ImmutableList.of(),
                                subqueryType, !scalar, in ? Optional.of(key.toSlot()) : Optional.empty(),
                                in ? Optional.of(threshold.toSlot()) : Optional.empty(),
                                correlated ? Optional.of(new EqualTo(key.toSlot(), threshold.toSlot())) : Optional.empty(),
                                scalar ? Optional.empty()
                                        : Optional.of(new MarkJoinSlotReference(new ExprId(10004), "mark", false)),
                                scalar, false, producer, right);
                        // Keep all original outputs, including the right scalar or
                        // mark slot. Two v19 requests must share one added producer.
                        LogicalProject<?> project = new LogicalProject<>(ImmutableList.<NamedExpression>builder()
                                .addAll(apply.getOutput())
                                .add(new Alias(new ExprId(10010), new Cast(state.toSlot(), type.withBeExecVersion(19))))
                                .add(new Alias(new ExprId(10011), new Cast(state.toSlot(), type.withBeExecVersion(20))))
                                .add(new Alias(new ExprId(10012), new Cast(state.toSlot(), type.withBeExecVersion(19))))
                                .build(), apply);
                        LogicalProject<?> rewritten = (LogicalProject<?>) PlanChecker.from(context, project)
                                .applyTopDown(new PushDownAggStateCast())
                                .applyTopDown(ExpressionNormalizationAndOptimization.FULL_RULE_INSTANCE).getPlan();
                        LogicalApply<?, ?> result = (LogicalApply<?, ?>) rewritten.child();
                        Assertions.assertEquals(apply.right(), result.right());
                        Assertions.assertEquals(apply.getCorrelationSlot(), result.getCorrelationSlot());
                        Assertions.assertEquals(apply.getCorrelationFilter(), result.getCorrelationFilter());
                        Assertions.assertEquals(apply.getCompareExpr(), result.getCompareExpr());
                        Assertions.assertEquals(apply.getTypeCoercionExpr(), result.getTypeCoercionExpr());
                        Assertions.assertEquals(apply.getMarkJoinSlotReference(), result.getMarkJoinSlotReference());
                        Assertions.assertEquals(apply.getSubqueryType(), result.getSubqueryType());
                        Assertions.assertEquals(apply.isNot(), result.isNot());
                        Assertions.assertEquals(apply.isMarkJoinSlotNotNull(), result.isMarkJoinSlotNotNull());
                        Assertions.assertEquals(apply.isNeedAddSubOutputToProjects(),
                                result.isNeedAddSubOutputToProjects());
                        int originalSize = apply.getOutput().size();
                        Assertions.assertEquals(apply.getOutput(), rewritten.getProjects().subList(0, originalSize));
                        Assertions.assertEquals(rewritten.getProjects().get(originalSize).child(0),
                                rewritten.getProjects().get(originalSize + 2).child(0));
                        Assertions.assertEquals(ImmutableList.of(21, 19, 20), result.left().getOutput().stream()
                                .filter(slot -> slot.getDataType() instanceof AggStateType)
                                .map(slot -> ((AggStateType) slot.getDataType()).getBeExecVersion())
                                .collect(Collectors.toList()));
                        Assertions.assertEquals(rewritten, PlanChecker.from(context, rewritten)
                                .applyTopDown(new PushDownAggStateCast()).getPlan());
                    }
                }
                // A right scalar state is not a forwarded left slot. Keep its cast;
                // changing this side also requires the scalar subquery's NULL rules.
                Alias rightState = new Alias(new ExprId(10005), new StateCombinator(
                        ImmutableList.of(new Nullable(new IntegerLiteral(2))),
                        new Avg(new Nullable(new IntegerLiteral(2)))), "right_state");
                LogicalApply<?, ?> rightApply = new LogicalApply<>(ImmutableList.of(), SubQueryType.SCALAR_SUBQUERY,
                        false, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), true, false,
                        producer, new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(),
                                ImmutableList.of(rightState)));
                LogicalProject<?> rightCast = new LogicalProject<>(ImmutableList.of(
                        new Alias(new ExprId(10013), new Cast(rightState.toSlot(), type.withBeExecVersion(19)))),
                        rightApply);
                Assertions.assertEquals(rightCast, PlanChecker.from(context, rightCast)
                        .applyTopDown(new PushDownAggStateCast()).getPlan());
            }
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testGenerateKeepsOutputsAndCodecConsumers() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            for (boolean combine : new boolean[] {false, true}) {
                Alias value = new Alias(new Nullable(new IntegerLiteral(2)), "v");
                LogicalOneRowRelation row = new LogicalOneRowRelation(
                        StatementScopeIdGenerator.newRelationId(), ImmutableList.of(value));
                Alias state = new Alias(combine
                        ? new CombineCombinator(ImmutableList.of(value.toSlot()), new Avg(value.toSlot()))
                        : new StateCombinator(ImmutableList.of(value.toSlot()), new Avg(value.toSlot())), "s");
                Plan producer = combine
                        ? new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(state), row)
                        : new LogicalProject<>(ImmutableList.of(state), row);
                Slot x = new SlotReference("x", StringType.INSTANCE, true);
                LogicalGenerate<?> generate = new LogicalGenerate<>(ImmutableList.of(
                        new ExplodeSplit(new StringLiteral("a,b"), new StringLiteral(","))), ImmutableList.of(x),
                        ImmutableList.of(ImmutableList.of("x")),
                        ImmutableList.of(new EqualTo(x, new StringLiteral("a"))), producer);
                AggStateType type = (AggStateType) state.getDataType();
                // Keep the original state and generator output. Two consumers of
                // codec 19 must share one producer; codec 20 needs its own producer.
                LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(state.toSlot(), x,
                        new Alias(new Cast(state.toSlot(), type.withBeExecVersion(19))),
                        new Alias(new Cast(state.toSlot(), type.withBeExecVersion(20))),
                        new Alias(new Cast(state.toSlot(), type.withBeExecVersion(19)))), generate);
                LogicalProject<?> rewritten = (LogicalProject<?>) PlanChecker.from(context, project)
                        .applyTopDown(new PushDownAggStateCast())
                        .applyTopDown(ExpressionNormalizationAndOptimization.FULL_RULE_INSTANCE).getPlan();
                LogicalGenerate<?> result = (LogicalGenerate<?>) rewritten.child();
                Assertions.assertEquals(generate.getGenerators(), result.getGenerators());
                Assertions.assertEquals(generate.getGeneratorOutput(), result.getGeneratorOutput());
                Assertions.assertEquals(generate.getExpandColumnAlias(), result.getExpandColumnAlias());
                Assertions.assertEquals(generate.getConjuncts(), result.getConjuncts());
                Assertions.assertEquals(state.toSlot(), rewritten.getProjects().get(0));
                Assertions.assertEquals(x, rewritten.getProjects().get(1));
                Assertions.assertEquals(rewritten.getProjects().get(2).child(0),
                        rewritten.getProjects().get(4).child(0));
                Assertions.assertEquals(ImmutableList.of(21, 19, 20), result.child().getOutput().stream()
                        .map(slot -> ((AggStateType) slot.getDataType()).getBeExecVersion())
                        .collect(Collectors.toList()));
                Assertions.assertEquals(rewritten, PlanChecker.from(context, rewritten)
                        .applyTopDown(new PushDownAggStateCast()).getPlan());

                // EXPLODE can also create a state slot from an array. That slot is
                // not a forwarded child slot. Keep its cast for normal validation.
                Slot emitted = new SlotReference("emitted", type, true);
                LogicalGenerate<?> stateGenerator = new LogicalGenerate<>(
                        ImmutableList.of(new Explode(new Array(state.toSlot()))), ImmutableList.of(emitted), producer);
                LogicalProject<?> generatedCast = new LogicalProject<>(ImmutableList.of(
                        new Alias(new Cast(emitted, type.withBeExecVersion(19)))), stateGenerator);
                Assertions.assertEquals(generatedCast, PlanChecker.from(context, generatedCast)
                        .applyTopDown(new PushDownAggStateCast()).getPlan());
            }
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testGroupedStateKeepsKeysAndCodecConsumers() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            Expression value = new Nullable(new IntegerLiteral(2));
            Alias state = new Alias(new StateCombinator(ImmutableList.of(value), new Avg(value)), "s");
            LogicalOneRowRelation row = new LogicalOneRowRelation(
                    StatementScopeIdGenerator.newRelationId(), ImmutableList.of(state));
            // One grouped slot is enough to inspect the DISTINCT boundary. Keep
            // its original consumer and request both legacy codecs above it.
            LogicalAggregate<?> distinct = new LogicalAggregate<>(ImmutableList.of(state.toSlot()),
                    ImmutableList.of(state.toSlot()), row);
            AggStateType type = (AggStateType) state.getDataType();
            LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(state.toSlot(),
                    new Alias(new Cast(state.toSlot(), type.withBeExecVersion(19))),
                    new Alias(new Cast(state.toSlot(), type.withBeExecVersion(20)))), distinct);
            LogicalProject<?> rewritten = (LogicalProject<?>) PlanChecker.from(context, project)
                    .applyTopDown(new PushDownAggStateCast())
                    .applyTopDown(ExpressionNormalizationAndOptimization.FULL_RULE_INSTANCE).getPlan();
            LogicalAggregate<?> grouped = (LogicalAggregate<?>) rewritten.child();
            Assertions.assertEquals(distinct.getGroupByExpressions(), grouped.getGroupByExpressions());
            Assertions.assertEquals(state.toSlot(), grouped.getOutputExpressions().get(0));
            Assertions.assertEquals(3, grouped.getOutputExpressions().size());
            for (int i = 1; i <= 2; i++) {
                Expression result = grouped.getOutputExpressions().get(i).child(0);
                Assertions.assertInstanceOf(AnyValue.class, result);
                Assertions.assertInstanceOf(Slot.class, result.child(0));
                Assertions.assertEquals(18 + i, ((AggStateType) result.getDataType()).getBeExecVersion());
                Assertions.assertEquals(state.nullable(), result.nullable());
            }
            Assertions.assertEquals(rewritten, PlanChecker.from(context, rewritten)
                    .applyTopDown(new PushDownAggStateCast()).getPlan());

            // A forward cast is already legal. Keep it above the old grouping key;
            // a fresh newer state can distinguish values that the old key merges.
            Alias oldState = new Alias(((StateCombinator) state.child(0))
                    .withChildrenAndBeExecVersion(ImmutableList.of(value), 19), "old");
            Slot old = oldState.toSlot();
            LogicalAggregate<?> oldGroup = new LogicalAggregate<>(ImmutableList.of(old),
                    ImmutableList.of(old), new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(),
                            ImmutableList.of(oldState)));
            LogicalProject<?> forward = new LogicalProject<>(ImmutableList.of(new Alias(new Cast(old, type))), oldGroup);
            Assertions.assertEquals(forward, PlanChecker.from(context, forward)
                    .applyTopDown(new PushDownAggStateCast()).getPlan());
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testUnionKeepsDistinctBoundary() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            for (Expression input : ImmutableList.of(new IntegerLiteral(2), new Random())) {
                // DISTINCT must retain its comparison columns, even when the
                // producer could use a different codec without changing its value.
                Alias state = new Alias(new StateCombinator(ImmutableList.of(input), new Avg(input)), "s");
                Slot output = new Alias(state.toSlot(), "u").toSlot();
                LogicalUnion union = new LogicalUnion(Qualifier.DISTINCT, ImmutableList.of(output), ImmutableList.of(),
                        ImmutableList.of(ImmutableList.of(state)), false, ImmutableList.of());
                LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(output,
                        new Alias(new Cast(output, ((AggStateType) output.getDataType()).withBeExecVersion(19)))),
                        union);
                Assertions.assertEquals(project, PlanChecker.from(context, project)
                        .applyTopDown(new PushDownAggStateCast()).getPlan());
            }
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testScalarCodecConsumersShareVolatileInput() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            // Each representation contains one row and one random call. Keep the
            // original state and request two more codecs from the same producer.
            for (int shape = 0; shape < 3; shape++) {
                Random random = new Random();
                Alias state = new Alias(new StateCombinator(ImmutableList.of(random), new Avg(random)), "s");
                LogicalOneRowRelation row = new LogicalOneRowRelation(
                        StatementScopeIdGenerator.newRelationId(), ImmutableList.of(state));
                Plan child = row;
                Slot output = state.toSlot();
                if (shape == 1) {
                    child = new LogicalProject<>(ImmutableList.of(state), new LogicalOneRowRelation(
                            StatementScopeIdGenerator.newRelationId(), ImmutableList.of(new Alias(new IntegerLiteral(1)))));
                } else if (shape == 2) {
                    output = new Alias(state.toSlot(), "u").toSlot();
                    child = new LogicalUnion(Qualifier.ALL, ImmutableList.of(output), ImmutableList.of(),
                            ImmutableList.of(ImmutableList.of(state)), false, ImmutableList.of());
                }
                AggStateType type = (AggStateType) output.getDataType();
                LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(output,
                        new Alias(new Cast(output, type.withBeExecVersion(19))),
                        new Alias(new Cast(output, type.withBeExecVersion(20)))), child);
                Plan rewritten = PlanChecker.from(context, project)
                        .applyTopDown(new PushDownAggStateCast())
                        .applyTopDown(ExpressionNormalizationAndOptimization.FULL_RULE_INSTANCE).getPlan();
                List<Expression> expressions = rewritten.<Plan>collectToList(p -> true).stream()
                        .flatMap(p -> p.getExpressions().stream()).collect(Collectors.toList());
                List<Expression> producers = expressions.stream()
                        .flatMap(e -> e.<Expression>collectToList(StateCombinator.class::isInstance).stream())
                        .collect(Collectors.toList());
                Assertions.assertEquals(ImmutableList.of(19, 20, 21), producers.stream()
                        .map(e -> ((AggStateType) e.getDataType()).getBeExecVersion()).sorted()
                        .collect(Collectors.toList()), "shape=" + shape + "\n" + rewritten.treeString());
                Assertions.assertEquals(1, expressions.stream()
                        .flatMap(e -> e.<Expression>collectToList(Random.class::isInstance).stream()).count());
                // Sharing the raw input is essential. Repeating random() for each
                // state would produce different values for the three consumers.
                Assertions.assertInstanceOf(Slot.class, producers.get(0).child(0));
                for (Expression producer : producers) {
                    Assertions.assertEquals(producers.get(0).child(0), producer.child(0));
                }
                Assertions.assertEquals(output, rewritten.getOutput().get(0));
                Assertions.assertEquals(rewritten, PlanChecker.from(context, rewritten)
                        .applyTopDown(new PushDownAggStateCast()).getPlan());
            }
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testUnionKeepsConsumersAndMapsEachBranch() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            for (boolean combine : new boolean[] {false, true}) {
                List<Plan> branches = new ArrayList<>();
                List<List<SlotReference>> branchOutputs = new ArrayList<>();
                List<Alias> inputs = new ArrayList<>();
                // One literal row per branch is enough. UNION exposes only the
                // second child output, so its ordinal map must select the state.
                for (int value : new int[] {2, 3}) {
                    Alias input = new Alias(new Nullable(new IntegerLiteral(value)), "v");
                    inputs.add(input);
                    LogicalOneRowRelation row = new LogicalOneRowRelation(
                            StatementScopeIdGenerator.newRelationId(), ImmutableList.of(input));
                    Alias state = new Alias(combine
                            ? new CombineCombinator(ImmutableList.of(input.toSlot()), new Avg(input.toSlot()))
                            : new StateCombinator(ImmutableList.of(input.toSlot()), new Avg(input.toSlot())), "s");
                    branches.add(combine
                            ? new LogicalAggregate<>(ImmutableList.of(input.toSlot()),
                                    ImmutableList.of(input.toSlot(), state), row)
                            : new LogicalProject<>(ImmutableList.of(input.toSlot(), state), row));
                    branchOutputs.add(ImmutableList.of((SlotReference) state.toSlot()));
                }
                Slot unionOutput = new Alias(branchOutputs.get(0).get(0), "u").toSlot();
                LogicalUnion union = new LogicalUnion(Qualifier.ALL, ImmutableList.of(unionOutput),
                        branchOutputs, ImmutableList.of(), false, branches);
                AggStateType type = (AggStateType) unionOutput.getDataType();
                // Keep a v21 consumer and add v19/v20 consumers. Repeated v19 casts
                // must share one added producer. None may replace the v21 output.
                LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(unionOutput,
                        new Alias(new Cast(unionOutput, type.withBeExecVersion(19))),
                        new Alias(new Cast(unionOutput, type.withBeExecVersion(20))),
                        new Alias(new Cast(unionOutput, type.withBeExecVersion(19)))), union);
                // Inspect final producers after the same cast-normalization job
                // that follows this rule in the production rewrite sequence.
                LogicalProject<?> rewritten = (LogicalProject<?>) PlanChecker.from(context, project)
                        .applyTopDown(new PushDownAggStateCast())
                        .applyTopDown(ExpressionNormalizationAndOptimization.FULL_RULE_INSTANCE).getPlan();
                Assertions.assertEquals(unionOutput, rewritten.getProjects().get(0));
                Assertions.assertEquals(rewritten.getProjects().get(1).child(0),
                        rewritten.getProjects().get(3).child(0));
                LogicalUnion newUnion = (LogicalUnion) rewritten.child();
                Assertions.assertEquals(Qualifier.ALL, newUnion.getQualifier());
                Assertions.assertEquals(3, newUnion.getOutput().size());
                Assertions.assertEquals(unionOutput, newUnion.getOutput().get(0));
                for (int i = 0; i < 2; i++) {
                    Assertions.assertEquals(branchOutputs.get(i).get(0), newUnion.getRegularChildOutput(i).get(0));
                    List<Expression> producers = newUnion.child(i).<Plan>collectToList(p -> true).stream()
                            .flatMap(p -> p.getExpressions().stream())
                            .flatMap(e -> e.<Expression>collectToList(x -> x instanceof StateCombinator
                                    || x instanceof CombineCombinator).stream()).collect(Collectors.toList());
                    Assertions.assertEquals(3, producers.size());
                    Assertions.assertEquals(ImmutableList.of(19, 20, 21), producers.stream()
                            .map(e -> ((AggStateType) e.getDataType()).getBeExecVersion())
                            .sorted().collect(Collectors.toList()),
                            "combine=" + combine + ", branch=" + i + "\n" + rewritten.treeString());
                    for (Expression producer : producers) {
                        // Scalar normalization can inline the literal. An aggregate
                        // can keep its slot. Both forms must refer to this branch.
                        Alias input = inputs.get(i);
                        Assertions.assertTrue(ImmutableList.of(input.toSlot(), input.child(0))
                                .contains(producer.child(0)), "branch=" + i + ", input=" + producer.child(0));
                    }
                }
                Assertions.assertEquals(rewritten, PlanChecker.from(context, rewritten)
                        .applyTopDown(new PushDownAggStateCast()).getPlan());
            }
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testJoinPreservesConsumersAndNullExtension() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            // One literal row per child is enough to verify lineage. Check every join
            // type and each visible side; semi/anti joins expose only one child's state.
            for (JoinType joinType : JoinType.values()) {
                for (boolean combine : new boolean[] {false, true}) {
                    for (boolean producerOnLeft : new boolean[] {false, true}) {
                        Alias key = new Alias(new IntegerLiteral(1), "k");
                        Alias value = new Alias(new Nullable(new IntegerLiteral(2)), "v");
                        LogicalOneRowRelation input = new LogicalOneRowRelation(
                                StatementScopeIdGenerator.newRelationId(), ImmutableList.of(key, value));
                        Alias state = new Alias(combine
                                ? new CombineCombinator(ImmutableList.of(value.toSlot()), new Avg(value.toSlot()))
                                : new StateCombinator(ImmutableList.of(value.toSlot()), new Avg(value.toSlot())), "s");
                        Plan producer = combine ? new LogicalAggregate<>(ImmutableList.of(key.toSlot()),
                                ImmutableList.of(key.toSlot(), state), input)
                                : new LogicalProject<>(ImmutableList.of(key.toSlot(), state), input);
                        // Binding retains this alias below JOIN until after the first
                        // cast-validation pass. The rule must resolve it as well.
                        producer = new LogicalSubQueryAlias<>(ImmutableList.of("a"), producer);
                        Alias dimensionKey = new Alias(new IntegerLiteral(1), "d");
                        LogicalOneRowRelation dimension = new LogicalOneRowRelation(
                                StatementScopeIdGenerator.newRelationId(), ImmutableList.of(dimensionKey));
                        LogicalJoin<?, ?> join = new LogicalJoin<>(joinType,
                                ImmutableList.of(new EqualTo(key.toSlot(), dimensionKey.toSlot())), ImmutableList.of(),
                                producerOnLeft ? producer : dimension, producerOnLeft ? dimension : producer, null);
                        Optional<Slot> source = join.getOutput().stream().filter(state.toSlot()::equals).findFirst();
                        if (!source.isPresent()) {
                            continue; // This semi/anti join does not expose the producer's side.
                        }
                        AggStateType target = ((AggStateType) state.getDataType()).withBeExecVersion(19);
                        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(source.get(),
                                new Alias(new Cast(source.get(), target), "old"),
                                new Alias(new Cast(source.get(), target), "old_again")), join);
                        LogicalProject<?> rewritten = (LogicalProject<?>) PlanChecker.from(context, project)
                                .applyTopDown(new PushDownAggStateCast()).getPlan();
                        Assertions.assertEquals(source.get(), rewritten.getProjects().get(0));
                        Slot converted = (Slot) rewritten.getProjects().get(1).child(0);
                        Assertions.assertEquals(target, converted.getDataType());
                        Assertions.assertEquals(source.get().nullable(), converted.nullable());
                        Assertions.assertEquals(converted, rewritten.getProjects().get(2).child(0));
                        LogicalJoin<?, ?> newJoin = (LogicalJoin<?, ?>) rewritten.child();
                        Assertions.assertEquals(joinType, newJoin.getJoinType());
                        Assertions.assertEquals(join.getHashJoinConjuncts(), newJoin.getHashJoinConjuncts());
                        Plan newProducer = newJoin.child(producerOnLeft ? 0 : 1).child(0);
                        Assertions.assertEquals(3, newProducer.getOutput().size());
                        Assertions.assertEquals(state.toSlot(), newProducer.getOutput().get(1));
                        Assertions.assertEquals(target, newProducer.getOutput().get(2).getDataType());
                        Assertions.assertEquals(rewritten, PlanChecker.from(context, rewritten)
                                .applyTopDown(new PushDownAggStateCast()).getPlan());
                    }
                }
            }
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testBothJoinChildrenKeepTheirOwnProducers() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            List<Plan> producers = new ArrayList<>();
            List<NamedExpression> casts = new ArrayList<>();
            for (int value : new int[] {2, 3}) {
                Alias input = new Alias(new Nullable(new IntegerLiteral(value)), "v");
                LogicalOneRowRelation row = new LogicalOneRowRelation(
                        StatementScopeIdGenerator.newRelationId(), ImmutableList.of(input));
                Alias state = new Alias(new CombineCombinator(
                        ImmutableList.of(input.toSlot()), new Avg(input.toSlot())), "s");
                producers.add(new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(state), row));
                casts.add(new Alias(new Cast(state.toSlot(),
                        ((AggStateType) state.getDataType()).withBeExecVersion(19))));
            }
            // Different values make child identity significant. Each cast must use
            // its own producer, even though the two states have the same SQL type.
            LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.CROSS_JOIN,
                    ImmutableList.of(), ImmutableList.of(), producers.get(0), producers.get(1), null);
            LogicalProject<?> project = new LogicalProject<>(casts, join);
            LogicalProject<?> rewritten = (LogicalProject<?>) PlanChecker.from(context, project)
                    .applyTopDown(new PushDownAggStateCast()).getPlan();
            for (int i = 0; i < 2; i++) {
                Slot converted = (Slot) rewritten.getProjects().get(i).child(0);
                Plan producer = rewritten.child().child(i);
                Assertions.assertEquals(2, producer.getOutput().size());
                Assertions.assertEquals(producers.get(i).getOutput().get(0), producer.getOutput().get(0));
                Assertions.assertEquals(converted, producer.getOutput().get(1));
            }
            Assertions.assertNotEquals(rewritten.getProjects().get(0).child(0),
                    rewritten.getProjects().get(1).child(0));
        } finally {
            Config.be_exec_version = version;
        }
    }

    @Test
    void testMarkJoinKeepsMarkSlot() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            ConnectContext context = MemoTestUtils.createConnectContext();
            Alias value = new Alias(new Nullable(new IntegerLiteral(2)), "v");
            LogicalOneRowRelation input = new LogicalOneRowRelation(
                    StatementScopeIdGenerator.newRelationId(), ImmutableList.of(value));
            Alias state = new Alias(new CombineCombinator(
                    ImmutableList.of(value.toSlot()), new Avg(value.toSlot())), "s");
            LogicalAggregate<?> aggregate = new LogicalAggregate<>(
                    ImmutableList.of(), ImmutableList.of(state), input);
            LogicalOneRowRelation dimension = new LogicalOneRowRelation(
                    StatementScopeIdGenerator.newRelationId(), ImmutableList.of(new Alias(new IntegerLiteral(1))));
            MarkJoinSlotReference mark = new MarkJoinSlotReference("mark");
            LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN, ImmutableList.of(),
                    ImmutableList.of(), new DistributeHint(DistributeType.NONE), Optional.of(mark),
                    aggregate, dimension, null);
            AggStateType target = ((AggStateType) state.getDataType()).withBeExecVersion(19);
            LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(mark,
                    new Alias(new Cast(state.toSlot(), target))), join);
            LogicalProject<?> rewritten = (LogicalProject<?>) PlanChecker.from(context, project)
                    .applyTopDown(new PushDownAggStateCast()).getPlan();
            LogicalJoin<?, ?> newJoin = (LogicalJoin<?, ?>) rewritten.child();
            Assertions.assertEquals(Optional.of(mark), newJoin.getMarkJoinSlotReference());
            Assertions.assertEquals(mark, rewritten.getProjects().get(0));
            Assertions.assertInstanceOf(Slot.class, rewritten.getProjects().get(1).child(0));
            Assertions.assertEquals(target, rewritten.getProjects().get(1).getDataType());
        } finally {
            Config.be_exec_version = version;
        }
    }
}
