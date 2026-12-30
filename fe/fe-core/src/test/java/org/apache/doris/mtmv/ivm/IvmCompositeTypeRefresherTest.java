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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.rules.expression.check.CheckCast;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.TryCast;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.Repeat.RepeatType;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Optional;

class IvmCompositeTypeRefresherTest extends IvmDeltaTestBase {

    private static StructType structOf(String name, DataType type, boolean nullable) {
        return new StructType(ImmutableList.of(new StructField(name, type, nullable, "")));
    }

    @Test
    void testStackedLogicalProjectsWidenCompositeSlotAndOldMvFallback() {
        StructType requiredStruct = structOf("k", IntegerType.INSTANCE, false);
        StructType nullableStruct = structOf("k", IntegerType.INSTANCE, true);

        SlotReference kNullable = new SlotReference("k", IntegerType.INSTANCE, true);
        SlotReference kStaleNotNull = new SlotReference(kNullable.getExprId(), "k", IntegerType.INSTANCE,
                false, ImmutableList.of());
        SlotReference oldMvStruct = new SlotReference("__doris_ivm_old_mv_st", requiredStruct, true);
        SlotReference dmlFactor = new SlotReference(Column.IVM_DML_FACTOR_COL, IntegerType.INSTANCE, false);
        SlotReference sequence = new SlotReference(Column.SEQUENCE_COL, BigIntType.INSTANCE, false);

        LogicalEmptyRelation leaf = new LogicalEmptyRelation(new RelationId(301),
                ImmutableList.of(kNullable, oldMvStruct, dmlFactor, sequence));

        // Inner project holds stale NOT NULL k inside CreateNamedStruct (widened by AdjustNullable).
        Alias innerStructAlias = new Alias(new CreateNamedStruct(new StringLiteral("k"), kStaleNotNull), "st");
        LogicalProject<?> innerProject = new LogicalProject<>(
                ImmutableList.of(kStaleNotNull, innerStructAlias, oldMvStruct, dmlFactor, sequence), leaf);

        // Outer project references st with stale STRUCT<k:INT NOT NULL> (AdjustNullable skips StructType).
        SlotReference staleStructRef = new SlotReference(innerStructAlias.getExprId(), "st", requiredStruct,
                false, ImmutableList.of());
        LogicalProject<?> outerProject = new LogicalProject<>(
                ImmutableList.of(kStaleNotNull, staleStructRef, oldMvStruct, dmlFactor, sequence), innerProject);

        LogicalEmptyRelation rootPlan = new LogicalEmptyRelation(new RelationId(302),
                ImmutableList.of(kStaleNotNull, staleStructRef));
        MTMV mtmv = buildMtmvFromPlan(ImmutableList.of(
                new SlotReference("k", IntegerType.INSTANCE, false),
                new SlotReference("st", requiredStruct, false)));
        IvmIncrRefreshContext ctx = new IvmIncrRefreshContext(
                mtmv, new ConnectContext(), new IvmRewriteResult(), false);
        IvmDeltaRewriteResult rewriteResult = new IvmDeltaRewriteResult(
                outerProject, dmlFactor, sequence, 0,
                ImmutableSet.of(), ImmutableMap.of("st", oldMvStruct));

        Plan finalized = IvmDeltaRewriteHelper.INSTANCE.finalizeQuery(
                Pair.of(rootPlan, ImmutableList.of()), rewriteResult, ctx, Collections.emptyMap());
        LogicalProject<?> deleteSignProject = Assertions.assertInstanceOf(LogicalProject.class, finalized);
        NamedExpression stOut = deleteSignProject.getProjects().stream()
                .filter(e -> "st".equals(e.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("missing st output"));
        If ifExpr = Assertions.assertInstanceOf(If.class, ((Alias) stOut).child());
        Assertions.assertEquals(nullableStruct, ifExpr.getDataType());
        Assertions.assertEquals(nullableStruct, ifExpr.child(1).getDataType());
        Assertions.assertEquals(nullableStruct, ifExpr.child(2).getDataType());
        Assertions.assertInstanceOf(Cast.class, ifExpr.child(1));
    }

    @Test
    void testLogicalAggregateRefreshesCompositeGroupByAndOutput() {
        StructType requiredStruct = structOf("v", IntegerType.INSTANCE, false);
        StructType nullableStruct = structOf("v", IntegerType.INSTANCE, true);

        SlotReference vNullable = new SlotReference("v", IntegerType.INSTANCE, true);
        LogicalEmptyRelation leaf = new LogicalEmptyRelation(new RelationId(303), ImmutableList.of(vNullable));
        Alias widenedStruct = new Alias(new CreateNamedStruct(new StringLiteral("v"), vNullable), "st");
        LogicalProject<?> bottomProject = new LogicalProject<>(ImmutableList.of(widenedStruct), leaf);

        SlotReference staleSt = new SlotReference(widenedStruct.getExprId(), "st", requiredStruct,
                false, ImmutableList.of());
        LogicalAggregate<?> agg = new LogicalAggregate<>(
                ImmutableList.of(staleSt),
                ImmutableList.of(staleSt, new Alias(new Count(), "cnt")),
                true, Optional.empty(), bottomProject);

        LogicalAggregate<?> refreshed = Assertions.assertInstanceOf(
                LogicalAggregate.class, IvmCompositeTypeRefresher.refresh(agg));
        Assertions.assertEquals(nullableStruct, refreshed.getGroupByExpressions().get(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshed.getOutput().get(0).getDataType());
    }

    @Test
    void testLogicalUnionAlignsMixedCompositeBranchesAndOutput() {
        StructType requiredStruct = structOf("v", IntegerType.INSTANCE, false);
        StructType nullableStruct = structOf("v", IntegerType.INSTANCE, true);

        SlotReference b0St = new SlotReference("st", nullableStruct, false);
        SlotReference b1St = new SlotReference("st", requiredStruct, false);
        LogicalEmptyRelation branch0 = new LogicalEmptyRelation(new RelationId(304), ImmutableList.of(b0St));
        LogicalEmptyRelation branch1 = new LogicalEmptyRelation(new RelationId(305), ImmutableList.of(b1St));

        SlotReference unionOut = new SlotReference("st", requiredStruct, false);
        LogicalUnion union = new LogicalUnion(
                Qualifier.ALL,
                ImmutableList.of(unionOut),
                ImmutableList.of(ImmutableList.of(b0St), ImmutableList.of(b1St)),
                ImmutableList.of(),
                false,
                ImmutableList.of(branch0, branch1));

        LogicalUnion refreshed = Assertions.assertInstanceOf(
                LogicalUnion.class, IvmCompositeTypeRefresher.refresh(union));
        Assertions.assertEquals(nullableStruct, refreshed.getOutput().get(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshed.getRegularChildrenOutputs().get(0).get(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshed.getRegularChildrenOutputs().get(1).get(0).getDataType());
        Assertions.assertSame(branch0, refreshed.child(0));
        LogicalProject<?> wrappedBranch1 = Assertions.assertInstanceOf(LogicalProject.class, refreshed.child(1));
        Alias castAlias = Assertions.assertInstanceOf(Alias.class, wrappedBranch1.getProjects().get(0));
        Cast wideningCast = Assertions.assertInstanceOf(Cast.class, castAlias.child());
        Assertions.assertEquals(nullableStruct, wideningCast.getDataType());
        Assertions.assertTrue(CheckCast.check(requiredStruct, nullableStruct, true));
    }

    @Test
    void testLogicalRepeatPreservesOuterNullableWhileWideningCompositeType() {
        StructType requiredStruct = structOf("v", IntegerType.INSTANCE, false);
        StructType nullableStruct = structOf("v", IntegerType.INSTANCE, true);

        SlotReference vNullable = new SlotReference("v", IntegerType.INSTANCE, true);
        LogicalEmptyRelation leaf = new LogicalEmptyRelation(new RelationId(306), ImmutableList.of(vNullable));
        Alias widenedStruct = new Alias(new CreateNamedStruct(new StringLiteral("v"), vNullable), "st");
        LogicalProject<?> bottomProject = new LogicalProject<>(ImmutableList.of(widenedStruct), leaf);

        SlotReference staleRepeatSt = new SlotReference(widenedStruct.getExprId(), "st", requiredStruct,
                true, ImmutableList.of());
        LogicalRepeat<?> repeat = new LogicalRepeat<>(
                ImmutableList.of(ImmutableList.of(staleRepeatSt), ImmutableList.of()),
                ImmutableList.of(staleRepeatSt),
                RepeatType.GROUPING_SETS,
                bottomProject);

        LogicalRepeat<?> refreshed = Assertions.assertInstanceOf(
                LogicalRepeat.class, IvmCompositeTypeRefresher.refresh(repeat));
        Assertions.assertEquals(nullableStruct, refreshed.getGroupingSets().get(0).get(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshed.getOutput().get(0).getDataType());
        Assertions.assertTrue(refreshed.getOutput().get(0).nullable(),
                "LogicalRepeat grouping-set output must keep outer nullable=true");
    }

    @Test
    void testLogicalCteConsumerWidensCompositeTypeFromProducer() {
        StructType requiredStruct = structOf("v", IntegerType.INSTANCE, false);
        StructType nullableStruct = structOf("v", IntegerType.INSTANCE, true);

        SlotReference vNullable = new SlotReference("v", IntegerType.INSTANCE, true);
        LogicalEmptyRelation leaf = new LogicalEmptyRelation(new RelationId(307), ImmutableList.of(vNullable));
        Alias widenedStruct = new Alias(new CreateNamedStruct(new StringLiteral("v"), vNullable), "st");
        LogicalProject<?> producerProj = new LogicalProject<>(ImmutableList.of(widenedStruct), leaf);

        // Simulate consumer created before producer slot widened.
        SlotReference staleProducerSt = new SlotReference(widenedStruct.getExprId(), "st", requiredStruct,
                false, ImmutableList.of());
        LogicalEmptyRelation staleProducerStub = new LogicalEmptyRelation(
                new RelationId(308), ImmutableList.of(staleProducerSt));
        CTEId cteId = new CTEId(7);
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(
                new RelationId(309), cteId, "cte_struct", staleProducerStub);
        LogicalCTEProducer<?> producer = new LogicalCTEProducer<>(cteId, producerProj);
        LogicalCTEAnchor<?, ?> anchor = new LogicalCTEAnchor<>(cteId, producer, consumer);

        LogicalCTEAnchor<?, ?> refreshedAnchor = Assertions.assertInstanceOf(
                LogicalCTEAnchor.class, IvmCompositeTypeRefresher.refresh(anchor));
        LogicalCTEConsumer refreshedConsumer = Assertions.assertInstanceOf(
                LogicalCTEConsumer.class, refreshedAnchor.right());
        Assertions.assertEquals(nullableStruct, refreshedConsumer.getOutput().get(0).getDataType());
    }

    @Test
    void testLogicalFilterAndJoinAlignArrayOfStructComparison() {
        StructType requiredStruct = structOf("k", IntegerType.INSTANCE, false);
        StructType nullableStruct = structOf("k", IntegerType.INSTANCE, true);
        ArrayType nullableArrType = ArrayType.of(nullableStruct);

        SlotReference leftArr = new SlotReference("arr_l", nullableArrType, false);
        SlotReference rightArr = new SlotReference("arr_r", ArrayType.of(requiredStruct), false);
        LogicalEmptyRelation leftRel = new LogicalEmptyRelation(new RelationId(310), ImmutableList.of(leftArr));
        LogicalEmptyRelation rightRel = new LogicalEmptyRelation(new RelationId(311), ImmutableList.of(rightArr));

        // Filter comparing widened ARRAY<STRUCT<k:INT NULLABLE>> against narrower ARRAY<STRUCT<k:INT NOT NULL>>.
        Expression narrowerArrExpr = new Array(new CreateNamedStruct(new StringLiteral("k"), new IntegerLiteral(1)));
        LogicalFilter<?> filter = new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(leftArr, narrowerArrExpr)), leftRel);
        LogicalFilter<?> refreshedFilter = Assertions.assertInstanceOf(
                LogicalFilter.class, IvmCompositeTypeRefresher.refresh(filter));
        EqualTo filterEq = Assertions.assertInstanceOf(
                EqualTo.class, refreshedFilter.getConjuncts().iterator().next());
        Assertions.assertEquals(nullableArrType, filterEq.left().getDataType());
        Assertions.assertEquals(nullableArrType, filterEq.right().getDataType());
        Assertions.assertInstanceOf(Cast.class, filterEq.right());

        // Join comparing widened left array against narrower right array.
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(leftArr, rightArr)), leftRel, rightRel, null);
        LogicalJoin<?, ?> refreshedJoin = Assertions.assertInstanceOf(
                LogicalJoin.class, IvmCompositeTypeRefresher.refresh(join));
        EqualTo joinEq = Assertions.assertInstanceOf(EqualTo.class, refreshedJoin.getHashJoinConjuncts().get(0));
        Assertions.assertEquals(nullableArrType, joinEq.left().getDataType());
        Assertions.assertEquals(nullableArrType, joinEq.right().getDataType());
        Assertions.assertInstanceOf(Cast.class, joinEq.right());
    }

    @Test
    void testInnerProjectRelaxesCastTryCastAndAlignsMixedSiblingArms() {
        StructType nullableIntStruct = structOf("lo", IntegerType.INSTANCE, true);
        StructType requiredBigIntStruct = structOf("lo", BigIntType.INSTANCE, false);
        StructType nullableBigIntStruct = structOf("lo", BigIntType.INSTANCE, true);

        SlotReference minN = new SlotReference("min_n", IntegerType.INSTANCE, true);
        LogicalEmptyRelation leaf = new LogicalEmptyRelation(new RelationId(312), ImmutableList.of(minN));

        Expression widenedStruct = new CreateNamedStruct(new StringLiteral("lo"), minN);
        Expression constIntStruct = new CreateNamedStruct(new StringLiteral("lo"), new IntegerLiteral(0));
        Expression constBigIntStruct = new CreateNamedStruct(new StringLiteral("lo"), new BigIntLiteral(0L));

        Alias ifAlias = new Alias(new If(BooleanLiteral.TRUE, widenedStruct, constIntStruct), "if_st");
        Alias caseAlias = new Alias(new CaseWhen(
                ImmutableList.of(new WhenClause(BooleanLiteral.TRUE, constIntStruct)), widenedStruct), "case_st");
        Alias arrayAlias = new Alias(new Array(
                new Cast(widenedStruct, requiredBigIntStruct), constBigIntStruct), "arr_st");
        Alias tryCastAlias = new Alias(new TryCast(widenedStruct, requiredBigIntStruct), "try_st");
        Alias mapAlias = new Alias(new CreateMap(
                new IntegerLiteral(1), widenedStruct, new IntegerLiteral(2), constIntStruct), "map_st");

        LogicalProject<?> project = new LogicalProject<>(
                ImmutableList.of(ifAlias, caseAlias, arrayAlias, tryCastAlias, mapAlias), leaf);

        LogicalProject<?> refreshed = Assertions.assertInstanceOf(
                LogicalProject.class, IvmCompositeTypeRefresher.refresh(project));

        If refreshedIf = Assertions.assertInstanceOf(If.class, ((Alias) refreshed.getProjects().get(0)).child());
        Assertions.assertEquals(nullableIntStruct, refreshedIf.getDataType());
        Assertions.assertEquals(nullableIntStruct, refreshedIf.child(1).getDataType());
        Assertions.assertEquals(nullableIntStruct, refreshedIf.child(2).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedIf.child(2));

        CaseWhen refreshedCase = Assertions.assertInstanceOf(
                CaseWhen.class, ((Alias) refreshed.getProjects().get(1)).child());
        Assertions.assertEquals(nullableIntStruct, refreshedCase.getDataType());
        Assertions.assertEquals(nullableIntStruct, refreshedCase.getWhenClauses().get(0).getResult().getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedCase.getWhenClauses().get(0).getResult());
        Assertions.assertEquals(nullableIntStruct, refreshedCase.getDefaultValue().get().getDataType());

        Array refreshedArr = Assertions.assertInstanceOf(
                Array.class, ((Alias) refreshed.getProjects().get(2)).child());
        Assertions.assertEquals(ArrayType.of(nullableBigIntStruct), refreshedArr.getDataType());
        Assertions.assertEquals(nullableBigIntStruct, refreshedArr.child(0).getDataType());
        Assertions.assertEquals(nullableBigIntStruct, refreshedArr.child(1).getDataType());
        Assertions.assertTrue(CheckCast.check(nullableIntStruct, nullableBigIntStruct, true));
        Assertions.assertTrue(CheckCast.check(requiredBigIntStruct, nullableBigIntStruct, true));

        TryCast refreshedTryCast = Assertions.assertInstanceOf(
                TryCast.class, ((Alias) refreshed.getProjects().get(3)).child());
        Assertions.assertEquals(nullableBigIntStruct, refreshedTryCast.getDataType());

        CreateMap refreshedMap = Assertions.assertInstanceOf(
                CreateMap.class, ((Alias) refreshed.getProjects().get(4)).child());
        Assertions.assertEquals(MapType.of(IntegerType.INSTANCE, nullableIntStruct), refreshedMap.getDataType());
        Assertions.assertEquals(nullableIntStruct, refreshedMap.child(1).getDataType());
        Assertions.assertEquals(nullableIntStruct, refreshedMap.child(3).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedMap.child(3));
    }

    @Test
    void testLambdaArrayItemSlotWidensCompositeType() {
        StructType requiredStruct = structOf("k", IntegerType.INSTANCE, false);
        StructType nullableStruct = structOf("k", IntegerType.INSTANCE, true);

        SlotReference kNullable = new SlotReference("k", IntegerType.INSTANCE, true);
        LogicalEmptyRelation leaf = new LogicalEmptyRelation(new RelationId(313), ImmutableList.of(kNullable));

        Expression arrayExpr = new Array(new CreateNamedStruct(new StringLiteral("k"), kNullable));
        ArrayItemReference itemRef = new ArrayItemReference("x", arrayExpr);
        ArrayItemReference.ArrayItemSlot staleItemSlot = new ArrayItemReference.ArrayItemSlot(
                itemRef.getExprId(), "x", requiredStruct, true);
        Lambda lambda = new Lambda(ImmutableList.of("x"), staleItemSlot, ImmutableList.of(itemRef));
        ArrayMap arrayMap = new ArrayMap(lambda);

        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(new Alias(arrayMap, "arr")), leaf);
        LogicalProject<?> refreshed = Assertions.assertInstanceOf(
                LogicalProject.class, IvmCompositeTypeRefresher.refresh(project));
        ArrayMap refreshedMap = Assertions.assertInstanceOf(
                ArrayMap.class, ((Alias) refreshed.getProjects().get(0)).child());
        Assertions.assertEquals(ArrayType.of(nullableStruct), refreshedMap.getDataType());
        Lambda refreshedLambda = Assertions.assertInstanceOf(Lambda.class, refreshedMap.child(0));
        Assertions.assertEquals(nullableStruct, refreshedLambda.getRetType());
        Assertions.assertEquals(nullableStruct, refreshedLambda.getLambdaFunction().getDataType());
    }

    @Test
    void testRelaxCompositeNullabilityCoversArrayMapNestedStructAndPreservesMetadata() {
        StructField inputLeaf = new StructField("mn", VarcharType.createVarcharType(32), true, "");
        StructField targetLeaf = new StructField("mn", "MnOrig", VarcharType.createVarcharType(65533),
                false, "leaf comment", true);
        StructType inputNested = new StructType(ImmutableList.of(
                new StructField("inner", new StructType(ImmutableList.of(inputLeaf)), false, "")));
        StructType targetNested = new StructType(ImmutableList.of(
                new StructField("inner", "InnerOrig", new StructType(ImmutableList.of(targetLeaf)),
                        false, "outer comment", true)));

        StructType relaxedNested = Assertions.assertInstanceOf(StructType.class,
                IvmCompositeTypeRefresher.relaxCompositeNullability(inputNested, targetNested));
        StructField outerField = relaxedNested.getFields().get(0);
        Assertions.assertEquals("InnerOrig", outerField.getOriginalName());
        Assertions.assertTrue(outerField.isCommentSpecified());
        StructType relaxedInner = Assertions.assertInstanceOf(StructType.class, outerField.getDataType());
        StructField innerField = relaxedInner.getFields().get(0);
        Assertions.assertTrue(innerField.isNullable());
        Assertions.assertEquals("MnOrig", innerField.getOriginalName());
        Assertions.assertEquals("leaf comment", innerField.getComment());
        Assertions.assertTrue(innerField.isCommentSpecified());

        ArrayType relaxedArr = Assertions.assertInstanceOf(ArrayType.class,
                IvmCompositeTypeRefresher.relaxCompositeNullability(
                        ArrayType.of(inputNested), ArrayType.of(targetNested)));
        Assertions.assertEquals(relaxedNested, relaxedArr.getItemType());

        MapType relaxedMap = Assertions.assertInstanceOf(MapType.class,
                IvmCompositeTypeRefresher.relaxCompositeNullability(
                        MapType.of(inputNested, inputNested), MapType.of(targetNested, targetNested)));
        Assertions.assertEquals(relaxedNested, relaxedMap.getKeyType());
        Assertions.assertEquals(relaxedNested, relaxedMap.getValueType());

        // No-op Cast whose target only differed by non-null struct field is eliminated.
        StructType nullableInt = structOf("lo", IntegerType.INSTANCE, true);
        StructType requiredInt = structOf("lo", IntegerType.INSTANCE, false);
        SlotReference slot = new SlotReference("s", nullableInt, false);
        Assertions.assertSame(slot, IvmCompositeTypeRefresher.relaxCompositeCasts(new Cast(slot, requiredInt)));
        Assertions.assertSame(slot, IvmCompositeTypeRefresher.relaxCompositeCasts(new TryCast(slot, requiredInt)));
    }
}
