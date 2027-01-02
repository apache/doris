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

import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.TryCast;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayConcat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushBack;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.LogicalPlanBuilder;
import org.apache.doris.nereids.util.PlanConstructor;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class AdjustNullableTest {

    @Test
    void testAsofMatchConditionUsesChildNullability() {
        assertOtherConjunctNullability(JoinType.ASOF_LEFT_INNER_JOIN, false);
        assertOtherConjunctNullability(JoinType.ASOF_RIGHT_INNER_JOIN, false);
        assertOtherConjunctNullability(JoinType.ASOF_LEFT_OUTER_JOIN, false);
        assertOtherConjunctNullability(JoinType.ASOF_RIGHT_OUTER_JOIN, false);
    }

    @Test
    void testRegularOuterJoinOtherConditionUsesJoinOutputNullability() {
        assertOtherConjunctNullability(JoinType.LEFT_OUTER_JOIN, true);
    }

    private void assertOtherConjunctNullability(JoinType joinType, boolean rightNullable) {
        LogicalOlapScan left = new LogicalOlapScan(PlanConstructor.getNextRelationId(), PlanConstructor.student,
                ImmutableList.of(""));
        LogicalOlapScan right = new LogicalOlapScan(PlanConstructor.getNextRelationId(), PlanConstructor.student,
                ImmutableList.of(""));
        Expression hashCondition = new EqualTo(left.getOutput().get(0), right.getOutput().get(0));
        Expression matchCondition = new GreaterThan(left.getOutput().get(1), right.getOutput().get(1));
        LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) new LogicalPlanBuilder(left)
                .join(right, joinType, ImmutableList.of(hashCondition), ImmutableList.of(matchCondition))
                .build();

        LogicalJoin<?, ?> adjustedJoin = AdjustNullable.doVisitLogicalJoin(join, new HashMap<>(), false, false);
        GreaterThan adjustedCondition = (GreaterThan) adjustedJoin.getOtherJoinConjuncts().get(0);

        Assertions.assertFalse(((SlotReference) adjustedCondition.left()).nullable());
        Assertions.assertEquals(rightNullable, ((SlotReference) adjustedCondition.right()).nullable());
    }

    private static StructType structInt(String fieldName, boolean nullable) {
        return new StructType(ImmutableList.of(new StructField(fieldName, IntegerType.INSTANCE, nullable, "")));
    }

    private static StructType structBigInt(String fieldName, boolean nullable) {
        return new StructType(ImmutableList.of(new StructField(fieldName, BigIntType.INSTANCE, nullable, "")));
    }

    private static StructType structBool(String fieldName, boolean nullable) {
        return new StructType(ImmutableList.of(new StructField(fieldName, BooleanType.INSTANCE, nullable, "")));
    }

    @Test
    void testRefreshesCompositeFunctionsAndCastsAfterSlotWidening() {
        SlotReference kNotNull = new SlotReference("k", IntegerType.INSTANCE, false);
        SlotReference bNotNull = new SlotReference("b", BooleanType.INSTANCE, false);
        SlotReference kNullable = (SlotReference) kNotNull.withNullable(true);
        SlotReference bNullable = (SlotReference) bNotNull.withNullable(true);
        Plan leaf = new LogicalEmptyRelation(new RelationId(1), ImmutableList.of(kNullable, bNullable));

        Expression namedK = new CreateNamedStruct(new VarcharLiteral("k"), kNotNull);
        Expression constZero = new CreateNamedStruct(new VarcharLiteral("k"), new IntegerLiteral(0));
        Expression constBigZero = new CreateNamedStruct(new VarcharLiteral("k"), new BigIntLiteral(0L));

        Expression ifExpr = new If(BooleanLiteral.TRUE, namedK, constZero);
        Expression caseExpr = new CaseWhen(
                ImmutableList.of(new WhenClause(BooleanLiteral.TRUE, namedK)), constZero);
        Expression coalesceExpr = new Coalesce(namedK, constZero);
        Expression arrayCastExpr = new Array(new Cast(namedK, structBigInt("k", false)), constBigZero);
        Expression tryCastExpr = new TryCast(namedK, structBigInt("k", false));
        Expression mapExpr = new CreateMap(new VarcharLiteral("a"), namedK, new VarcharLiteral("b"), constZero);
        Expression concatExpr = new ArrayConcat(new Array(namedK), new Array(constZero));

        Expression namedB = new CreateNamedStruct(new VarcharLiteral("b"), bNotNull);
        Expression constTrue = new CreateNamedStruct(new VarcharLiteral("b"), BooleanLiteral.TRUE);
        Expression pushForward = new ArrayPushBack(new Array(namedB), constTrue);
        Expression pushReverse = new ArrayPushBack(new Array(constTrue), namedB);

        LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(
                new Alias(ifExpr, "if_st"),
                new Alias(caseExpr, "case_st"),
                new Alias(coalesceExpr, "coal_st"),
                new Alias(arrayCastExpr, "arr_st"),
                new Alias(tryCastExpr, "try_st"),
                new Alias(mapExpr, "map_st"),
                new Alias(concatExpr, "concat_st"),
                new Alias(pushForward, "push_fwd"),
                new Alias(pushReverse, "push_rev")), leaf);

        LogicalProject<?> adjusted = (LogicalProject<?>) new AdjustNullable(true).rewriteRoot(project, null);
        List<NamedExpression> out = adjusted.getProjects();

        StructType expectedIntNullable = structInt("k", true);
        StructType expectedBigNullable = structBigInt("k", true);
        StructType expectedBoolNullable = structBool("b", true);

        Assertions.assertEquals(expectedIntNullable, out.get(0).getDataType());
        If adjustedIf = (If) out.get(0).child(0);
        Assertions.assertEquals(expectedIntNullable, adjustedIf.child(1).getDataType());
        Assertions.assertEquals(expectedIntNullable, adjustedIf.child(2).getDataType());

        Assertions.assertEquals(expectedIntNullable, out.get(1).getDataType());
        CaseWhen adjustedCase = (CaseWhen) out.get(1).child(0);
        Assertions.assertEquals(expectedIntNullable, adjustedCase.getWhenClauses().get(0).getResult().getDataType());
        Assertions.assertEquals(expectedIntNullable, adjustedCase.getDefaultValue().get().getDataType());

        Assertions.assertEquals(expectedIntNullable, out.get(2).getDataType());
        Coalesce adjustedCoalesce = (Coalesce) out.get(2).child(0);
        Assertions.assertEquals(expectedIntNullable, adjustedCoalesce.child(0).getDataType());
        Assertions.assertEquals(expectedIntNullable, adjustedCoalesce.child(1).getDataType());

        Assertions.assertEquals(ArrayType.of(expectedBigNullable), out.get(3).getDataType());
        Array adjustedArr = (Array) out.get(3).child(0);
        Assertions.assertEquals(expectedBigNullable, adjustedArr.child(0).getDataType());
        Assertions.assertEquals(expectedBigNullable, adjustedArr.child(1).getDataType());

        Assertions.assertTrue(out.get(4).child(0) instanceof TryCast);
        Assertions.assertEquals(expectedBigNullable, out.get(4).getDataType());

        Assertions.assertEquals(MapType.of(VarcharType.createVarcharType(1), expectedIntNullable),
                out.get(5).getDataType());
        CreateMap adjustedMap = (CreateMap) out.get(5).child(0);
        Assertions.assertEquals(expectedIntNullable, adjustedMap.child(1).getDataType());
        Assertions.assertEquals(expectedIntNullable, adjustedMap.child(3).getDataType());

        Assertions.assertEquals(ArrayType.of(expectedIntNullable), out.get(6).getDataType());
        ArrayConcat adjustedConcat = (ArrayConcat) out.get(6).child(0);
        Assertions.assertEquals(ArrayType.of(expectedIntNullable), adjustedConcat.child(0).getDataType());
        Assertions.assertEquals(ArrayType.of(expectedIntNullable), adjustedConcat.child(1).getDataType());

        Assertions.assertEquals(ArrayType.of(expectedBoolNullable), out.get(7).getDataType());
        ArrayPushBack adjustedPushFwd = (ArrayPushBack) out.get(7).child(0);
        Assertions.assertEquals(ArrayType.of(expectedBoolNullable), adjustedPushFwd.child(0).getDataType());
        Assertions.assertEquals(expectedBoolNullable, adjustedPushFwd.child(1).getDataType());

        Assertions.assertEquals(ArrayType.of(expectedBoolNullable), out.get(8).getDataType());
        ArrayPushBack adjustedPushRev = (ArrayPushBack) out.get(8).child(0);
        Assertions.assertEquals(ArrayType.of(expectedBoolNullable), adjustedPushRev.child(0).getDataType());
        Assertions.assertEquals(expectedBoolNullable, adjustedPushRev.child(1).getDataType());
    }

    @Test
    void testRefreshesLambdaAndArrayMapAndPredicates() {
        SlotReference kNotNull = new SlotReference("k", IntegerType.INSTANCE, false);
        SlotReference kNullable = (SlotReference) kNotNull.withNullable(true);
        Plan leaf = new LogicalEmptyRelation(new RelationId(2), ImmutableList.of(kNullable));

        Expression arrOfStruct = new Array(new CreateNamedStruct(new VarcharLiteral("k"), kNotNull));
        ArrayItemReference itemRef = new ArrayItemReference("x", arrOfStruct);
        Lambda lambda = new Lambda(ImmutableList.of("x"), itemRef.toSlot(), ImmutableList.of(itemRef));
        Alias arrayMapAlias = new Alias(new ArrayMap(lambda), "mapped");

        LogicalProject<Plan> innerProj = new LogicalProject<>(ImmutableList.of(
                new Alias(new CreateNamedStruct(new VarcharLiteral("k"), kNotNull), "st"),
                arrayMapAlias), leaf);

        Slot stOldSlot = new SlotReference(innerProj.getProjects().get(0).getExprId(),
                "st", structInt("k", false), false, ImmutableList.of());
        Expression constStruct = new CreateNamedStruct(new VarcharLiteral("k"), new IntegerLiteral(1));
        LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(
                new EqualTo(stOldSlot, constStruct),
                new InPredicate(stOldSlot, ImmutableList.of(constStruct))), innerProj);

        LogicalFilter<?> adjusted = (LogicalFilter<?>) new AdjustNullable(true).rewriteRoot(filter, null);
        StructType expectedStruct = structInt("k", true);

        LogicalProject<?> adjustedInner = (LogicalProject<?>) adjusted.child();
        Assertions.assertEquals(expectedStruct, adjustedInner.getOutput().get(0).getDataType());
        Assertions.assertEquals(ArrayType.of(expectedStruct), adjustedInner.getOutput().get(1).getDataType());

        for (Expression conjunct : adjusted.getConjuncts()) {
            if (conjunct instanceof EqualTo) {
                Assertions.assertEquals(expectedStruct, conjunct.child(0).getDataType());
                Assertions.assertEquals(expectedStruct, conjunct.child(1).getDataType());
            } else if (conjunct instanceof InPredicate) {
                Assertions.assertEquals(expectedStruct, ((InPredicate) conjunct).getCompareExpr().getDataType());
                Assertions.assertEquals(expectedStruct, ((InPredicate) conjunct).getOptions().get(0).getDataType());
            }
        }
    }

    @Test
    void testRefreshesUnionRepeatAndCteConsumer() {
        StructType notNullStruct = structInt("k", false);
        StructType nullableStruct = structInt("k", true);

        // 1. Mixed-nullability LogicalUnion (child 0 widened, child 1 still not-null struct)
        SlotReference c0 = new SlotReference("st", nullableStruct, false);
        SlotReference c1 = new SlotReference("st", notNullStruct, false);
        Plan left = new LogicalEmptyRelation(new RelationId(10), ImmutableList.of(c0));
        Plan right = new LogicalEmptyRelation(new RelationId(11), ImmutableList.of(c1));
        SlotReference unionOut = new SlotReference("st", notNullStruct, false);
        LogicalUnion union = new LogicalUnion(
                Qualifier.ALL,
                ImmutableList.of(unionOut),
                ImmutableList.of(ImmutableList.of(c0), ImmutableList.of(c1)),
                ImmutableList.of(),
                false,
                ImmutableList.of(left, right));

        LogicalUnion adjustedUnion = (LogicalUnion) new AdjustNullable(true).rewriteRoot(union, null);
        Assertions.assertEquals(nullableStruct, adjustedUnion.getOutput().get(0).getDataType());
        Assertions.assertEquals(nullableStruct, adjustedUnion.getRegularChildOutput(0).get(0).getDataType());
        Assertions.assertEquals(nullableStruct, adjustedUnion.getRegularChildOutput(1).get(0).getDataType());
        Assertions.assertTrue(adjustedUnion.child(1) instanceof LogicalProject);

        // 2. LogicalRepeat keeps grouping-set nullable=true while refreshing composite DataType
        SlotReference repeatChildSlot = new SlotReference("st", nullableStruct, false);
        Plan repeatLeaf = new LogicalEmptyRelation(new RelationId(12), ImmutableList.of(repeatChildSlot));
        SlotReference repeatGroupSlot = new SlotReference(repeatChildSlot.getExprId(),
                "st", notNullStruct, true, ImmutableList.of());
        LogicalRepeat<Plan> repeat = new LogicalRepeat<>(
                ImmutableList.of(ImmutableList.<Expression>of(repeatGroupSlot), ImmutableList.<Expression>of()),
                ImmutableList.<NamedExpression>of(repeatGroupSlot),
                LogicalRepeat.RepeatType.GROUPING_SETS,
                repeatLeaf);
        LogicalRepeat<?> adjustedRepeat = (LogicalRepeat<?>) new AdjustNullable(true).rewriteRoot(repeat, null);
        Assertions.assertTrue(adjustedRepeat.getOutput().get(0).nullable());
        Assertions.assertEquals(nullableStruct, adjustedRepeat.getOutput().get(0).getDataType());
        Assertions.assertEquals(nullableStruct, adjustedRepeat.getGroupingSets().get(0).get(0).getDataType());

        // 3. LogicalCTEConsumer propagates refreshed composite DataType from producer
        SlotReference kNotNull = new SlotReference("k", IntegerType.INSTANCE, false);
        SlotReference kNullable = (SlotReference) kNotNull.withNullable(true);
        Plan cteLeaf = new LogicalEmptyRelation(new RelationId(13), ImmutableList.of(kNullable));
        Alias producerAlias = new Alias(new CreateNamedStruct(new VarcharLiteral("k"), kNotNull), "st");
        LogicalProject<Plan> producerProj = new LogicalProject<>(ImmutableList.of(producerAlias), cteLeaf);
        CTEId cteId = StatementScopeIdGenerator.newCTEId();
        LogicalCTEProducer<Plan> producer = new LogicalCTEProducer<>(cteId, producerProj);
        Slot producerOldSlot = new SlotReference(producerAlias.getExprId(),
                "st", notNullStruct, false, ImmutableList.of());
        Slot consumerOldSlot = new SlotReference("st", notNullStruct, false);
        Map<Slot, Slot> c2p = new LinkedHashMap<>();
        c2p.put(consumerOldSlot, producerOldSlot);
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(
                new RelationId(14), cteId, "cte",
                c2p, ImmutableMultimap.of(producerOldSlot, consumerOldSlot));
        LogicalCTEAnchor<Plan, Plan> anchor = new LogicalCTEAnchor<>(cteId, producer, consumer);

        LogicalCTEAnchor<?, ?> adjustedAnchor =
                (LogicalCTEAnchor<?, ?>) new AdjustNullable(true).rewriteRoot(anchor, null);
        LogicalCTEConsumer adjustedConsumer = (LogicalCTEConsumer) adjustedAnchor.right();
        Assertions.assertEquals(nullableStruct, adjustedConsumer.getOutput().get(0).getDataType());
    }

    @Test
    void testDoesNotOverwriteNonCompositeTypeDifferences() {
        DataType v10 = VarcharType.createVarcharType(10);
        DataType v20 = VarcharType.createVarcharType(20);
        Assertions.assertFalse(AdjustNullable.differsOnlyInCompositeNullability(v10, v20));

        SlotReference childSlot = new SlotReference("s", v20, false);
        Plan leaf = new LogicalEmptyRelation(new RelationId(20), ImmutableList.of(childSlot));
        SlotReference refWithV10 = new SlotReference(childSlot.getExprId(), "s", v10, false, ImmutableList.of());
        LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(refWithV10), leaf);

        LogicalProject<?> adjusted = (LogicalProject<?>) new AdjustNullable(true).rewriteRoot(project, null);
        Assertions.assertEquals(v10, adjusted.getOutput().get(0).getDataType());
    }

    @Test
    void testRepairsPreSubstitutedCompositeNullabilityAndIdempotent() {
        // Simulates an earlier rewrite (such as ExpressionUtils.replace in IvmDupDeltaRewriter)
        // that already substituted a nullable leaf slot before AdjustNullable runs, leaving a
        // stale NOT NULL target on Cast and mismatched sibling composite types on Array/If/Lambda.
        SlotReference kNullable = new SlotReference("k", IntegerType.INSTANCE, true);
        Plan leaf = new LogicalEmptyRelation(new RelationId(30), ImmutableList.of(kNullable));

        StructType bigintNotNull = new StructType(ImmutableList.of(
                new StructField("k", BigIntType.INSTANCE, false, "")));
        StructType bigintNullable = new StructType(ImmutableList.of(
                new StructField("k", BigIntType.INSTANCE, true, "")));
        StructType intNotNull = structInt("k", false);
        StructType intNullable = structInt("k", true);

        CreateNamedStruct widenedStruct = new CreateNamedStruct(new VarcharLiteral("k"), kNullable);
        Expression staleCastInArray = new Array(
                new Cast(widenedStruct, bigintNotNull),
                new CreateNamedStruct(new VarcharLiteral("k"), new BigIntLiteral(0L)));
        Expression mismatchedIf = new If(
                BooleanLiteral.TRUE,
                widenedStruct,
                new CreateNamedStruct(new VarcharLiteral("k"), new IntegerLiteral(0)));
        ArrayItemReference itemRef = new ArrayItemReference("x", new Array(widenedStruct));
        ArrayItemReference.ArrayItemSlot staleItemSlot =
                new ArrayItemReference.ArrayItemSlot(itemRef.getExprId(), "x", intNotNull, true);
        Expression staleLambda = new ArrayMap(new Lambda(ImmutableList.of("x"), staleItemSlot,
                ImmutableList.of(itemRef)));

        LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(
                new Alias(staleCastInArray, "arr_st"),
                new Alias(mismatchedIf, "if_st"),
                new Alias(staleLambda, "map_st")), leaf);

        LogicalProject<?> adjusted = (LogicalProject<?>) new AdjustNullable(true).rewriteRoot(project, null);
        Assertions.assertEquals(ArrayType.of(bigintNullable), adjusted.getOutput().get(0).getDataType());
        Assertions.assertEquals(intNullable, adjusted.getOutput().get(1).getDataType());
        Assertions.assertEquals(ArrayType.of(intNullable), adjusted.getOutput().get(2).getDataType());

        // Second pass must be an exact no-op (idempotent).
        LogicalProject<?> adjustedAgain = (LogicalProject<?>) new AdjustNullable(true).rewriteRoot(adjusted, null);
        Assertions.assertEquals(adjusted.getProjects(), adjustedAgain.getProjects());
    }
}
