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
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayConcat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushBack;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushFront;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySortedMerge;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NullIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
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
import org.apache.doris.nereids.types.StringType;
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

        SlotReference k0 = new SlotReference("k", IntegerType.INSTANCE, false);
        SlotReference v0Nullable = new SlotReference("v", IntegerType.INSTANCE, true);
        LogicalEmptyRelation leaf0 = new LogicalEmptyRelation(new RelationId(304), ImmutableList.of(k0, v0Nullable));
        Alias b0StAlias = new Alias(new CreateNamedStruct(new StringLiteral("v"), v0Nullable), "st");
        LogicalProject<?> branch0 = new LogicalProject<>(ImmutableList.of(k0, b0StAlias), leaf0);
        // Pass stale STRUCT<v:INT NOT NULL> in regularChildrenOutputs to exercise stale child-slot refresh.
        SlotReference staleB0St = new SlotReference(b0StAlias.getExprId(), "st", requiredStruct,
                false, ImmutableList.of());

        SlotReference k1 = new SlotReference("k", IntegerType.INSTANCE, false);
        SlotReference b1St = new SlotReference("st", requiredStruct, false);
        LogicalEmptyRelation branch1 = new LogicalEmptyRelation(new RelationId(305), ImmutableList.of(k1, b1St));

        SlotReference unionK = new SlotReference("k", IntegerType.INSTANCE, false);
        SlotReference unionK2 = new SlotReference("k2", IntegerType.INSTANCE, false);
        SlotReference unionOut = new SlotReference("st", requiredStruct, false);
        LogicalUnion union = new LogicalUnion(
                Qualifier.ALL,
                ImmutableList.of(unionK, unionK2, unionOut),
                ImmutableList.of(ImmutableList.of(k0, k0, staleB0St), ImmutableList.of(k1, k1, b1St)),
                ImmutableList.of(),
                false,
                ImmutableList.of(branch0, branch1));

        LogicalUnion refreshed = Assertions.assertInstanceOf(
                LogicalUnion.class, IvmCompositeTypeRefresher.refresh(union));
        Assertions.assertEquals(nullableStruct, refreshed.getOutput().get(2).getDataType());
        Assertions.assertEquals(nullableStruct, refreshed.getRegularChildrenOutputs().get(0).get(2).getDataType());
        Assertions.assertEquals(nullableStruct, refreshed.getRegularChildrenOutputs().get(1).get(2).getDataType());
        Assertions.assertSame(branch0, refreshed.child(0));
        LogicalProject<?> wrappedBranch1 = Assertions.assertInstanceOf(LogicalProject.class, refreshed.child(1));
        // Duplicate k1 pass-through is deduplicated by emittedSlots: [k1, Cast(b1St) AS st].
        Assertions.assertEquals(2, wrappedBranch1.getProjects().size());
        Assertions.assertEquals(k1, wrappedBranch1.getProjects().get(0));
        Alias castAlias = Assertions.assertInstanceOf(Alias.class, wrappedBranch1.getProjects().get(1));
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
        Assertions.assertEquals(nullableStruct,
                refreshedConsumer.getConsumerToProducerOutputMap().values().iterator().next().getDataType());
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

        // Join comparing widened left array against narrower right array in both hash and other conjuncts.
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(leftArr, rightArr)),
                ImmutableList.of(new EqualTo(leftArr, narrowerArrExpr)), leftRel, rightRel, null);
        LogicalJoin<?, ?> refreshedJoin = Assertions.assertInstanceOf(
                LogicalJoin.class, IvmCompositeTypeRefresher.refresh(join));
        EqualTo joinEq = Assertions.assertInstanceOf(EqualTo.class, refreshedJoin.getHashJoinConjuncts().get(0));
        Assertions.assertEquals(nullableArrType, joinEq.left().getDataType());
        Assertions.assertEquals(nullableArrType, joinEq.right().getDataType());
        Assertions.assertInstanceOf(Cast.class, joinEq.right());
        EqualTo otherEq = Assertions.assertInstanceOf(EqualTo.class, refreshedJoin.getOtherJoinConjuncts().get(0));
        Assertions.assertEquals(nullableArrType, otherEq.left().getDataType());
        Assertions.assertEquals(nullableArrType, otherEq.right().getDataType());
        Assertions.assertInstanceOf(Cast.class, otherEq.right());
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
        Alias coalesceAlias = new Alias(new Coalesce(widenedStruct, constIntStruct), "coal_st");
        Alias nvlAlias = new Alias(new Nvl(widenedStruct, constIntStruct), "nvl_st");

        LogicalProject<?> project = new LogicalProject<>(
                ImmutableList.of(ifAlias, caseAlias, arrayAlias, tryCastAlias, mapAlias, coalesceAlias, nvlAlias),
                leaf);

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

        Coalesce refreshedCoalesce = Assertions.assertInstanceOf(
                Coalesce.class, ((Alias) refreshed.getProjects().get(5)).child());
        Assertions.assertEquals(nullableIntStruct, refreshedCoalesce.getDataType());
        Assertions.assertEquals(nullableIntStruct, refreshedCoalesce.child(1).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedCoalesce.child(1));

        Nvl refreshedNvl = Assertions.assertInstanceOf(
                Nvl.class, ((Alias) refreshed.getProjects().get(6)).child());
        Assertions.assertEquals(nullableIntStruct, refreshedNvl.getDataType());
        Assertions.assertEquals(nullableIntStruct, refreshedNvl.child(1).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedNvl.child(1));
    }

    @Test
    void testAlignsAdditionalComplexFunctions() {
        StructType nullableStruct = structOf("v", IntegerType.INSTANCE, true);
        StructType requiredStruct = structOf("v", IntegerType.INSTANCE, false);
        ArrayType nullableArrType = ArrayType.of(nullableStruct);
        MapType nullableKeyMapType = MapType.of(nullableStruct, IntegerType.INSTANCE);

        SlotReference nNullable = new SlotReference("n", IntegerType.INSTANCE, true);
        SlotReference nullableMapSlot = new SlotReference("mp_n", nullableKeyMapType, false);
        SlotReference requiredMapSlot = new SlotReference("mp_r",
                MapType.of(requiredStruct, IntegerType.INSTANCE), false);
        LogicalEmptyRelation leaf = new LogicalEmptyRelation(
                new RelationId(314), ImmutableList.of(nNullable, nullableMapSlot, requiredMapSlot));

        Expression widenedStruct = new CreateNamedStruct(new StringLiteral("v"), nNullable);
        Expression constStruct = new CreateNamedStruct(new StringLiteral("v"), new IntegerLiteral(0));
        Expression widenedArr = new Array(widenedStruct);
        Expression constArr = new Array(constStruct);

        Alias concatAlias = new Alias(new ArrayConcat(widenedArr, constArr), "cat_arr");
        Alias nullIfAlias = new Alias(new NullIf(widenedStruct, constStruct), "ni_st");
        Alias pushBackAlias = new Alias(new ArrayPushBack(constArr, widenedStruct), "pb_arr");
        Alias pushFrontAlias = new Alias(new ArrayPushFront(constArr, widenedStruct), "pf_arr");
        Alias elemAtFwdAlias = new Alias(new ElementAt(nullableMapSlot, constStruct), "ea_fwd");
        Alias elemAtRevAlias = new Alias(new ElementAt(requiredMapSlot, widenedStruct), "ea_rev");

        ArrayItemReference leftRef = new ArrayItemReference("a", widenedArr);
        ArrayItemReference rightRef = new ArrayItemReference("b", constArr);
        ArrayItemReference.ArrayItemSlot staleA = new ArrayItemReference.ArrayItemSlot(
                leftRef.getExprId(), "a", requiredStruct, true);
        Lambda mergeLambda = new Lambda(ImmutableList.of("a", "b"), staleA, ImmutableList.of(leftRef, rightRef));
        Alias mergeAlias = new Alias(new ArraySortedMerge(mergeLambda, BooleanLiteral.TRUE), "sm_arr");

        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(
                concatAlias, nullIfAlias, pushBackAlias, pushFrontAlias, elemAtFwdAlias, elemAtRevAlias, mergeAlias),
                leaf);
        LogicalProject<?> refreshed = Assertions.assertInstanceOf(
                LogicalProject.class, IvmCompositeTypeRefresher.refresh(project));

        ArrayConcat refreshedConcat = Assertions.assertInstanceOf(
                ArrayConcat.class, ((Alias) refreshed.getProjects().get(0)).child());
        Assertions.assertEquals(nullableArrType, refreshedConcat.child(0).getDataType());
        Assertions.assertEquals(nullableArrType, refreshedConcat.child(1).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedConcat.child(1));

        NullIf refreshedNullIf = Assertions.assertInstanceOf(
                NullIf.class, ((Alias) refreshed.getProjects().get(1)).child());
        Assertions.assertEquals(nullableStruct, refreshedNullIf.child(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshedNullIf.child(1).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedNullIf.child(1));

        ArrayPushBack refreshedPb = Assertions.assertInstanceOf(
                ArrayPushBack.class, ((Alias) refreshed.getProjects().get(2)).child());
        Assertions.assertEquals(nullableArrType, refreshedPb.child(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshedPb.child(1).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedPb.child(0));

        ArrayPushFront refreshedPf = Assertions.assertInstanceOf(
                ArrayPushFront.class, ((Alias) refreshed.getProjects().get(3)).child());
        Assertions.assertEquals(nullableArrType, refreshedPf.child(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshedPf.child(1).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedPf.child(0));

        ElementAt refreshedEaFwd = Assertions.assertInstanceOf(
                ElementAt.class, ((Alias) refreshed.getProjects().get(4)).child());
        Assertions.assertEquals(nullableKeyMapType, refreshedEaFwd.child(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshedEaFwd.child(1).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedEaFwd.child(1));

        ElementAt refreshedEaRev = Assertions.assertInstanceOf(
                ElementAt.class, ((Alias) refreshed.getProjects().get(5)).child());
        Assertions.assertEquals(nullableKeyMapType, refreshedEaRev.child(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshedEaRev.child(1).getDataType());
        Assertions.assertInstanceOf(Cast.class, refreshedEaRev.child(0));
        Assertions.assertTrue(CheckCast.check(
                MapType.of(requiredStruct, IntegerType.INSTANCE), nullableKeyMapType, true));

        ArraySortedMerge refreshedMerge = Assertions.assertInstanceOf(
                ArraySortedMerge.class, ((Alias) refreshed.getProjects().get(6)).child());
        Lambda refreshedMergeLambda = Assertions.assertInstanceOf(Lambda.class, refreshedMerge.child(0));
        Assertions.assertEquals(nullableArrType,
                ((ArrayItemReference) refreshedMergeLambda.child(1)).child(0).getDataType());
        Assertions.assertEquals(nullableArrType,
                ((ArrayItemReference) refreshedMergeLambda.child(2)).child(0).getDataType());
        Assertions.assertEquals(nullableStruct, refreshedMergeLambda.getRetType());
        Assertions.assertDoesNotThrow(refreshedMerge::checkLegalityAfterRewrite);
    }

    @Test
    void testArraySortedMergeAlignsNarrowerWiderAndOrthogonalLambdaBodies() {
        StructType requiredV = structOf("v", IntegerType.INSTANCE, false);
        StructType nullableV = structOf("v", IntegerType.INSTANCE, true);
        ArrayType nullableVArr = ArrayType.of(nullableV);

        SlotReference idKey = new SlotReference("id", IntegerType.INSTANCE, false);
        SlotReference nNullable = new SlotReference("n", IntegerType.INSTANCE, true);
        SlotReference mNullable = new SlotReference("m", IntegerType.INSTANCE, true);

        Expression widenedArr = new Array(new CreateNamedStruct(new StringLiteral("v"), nNullable));
        Expression keyArr = new Array(new CreateNamedStruct(new StringLiteral("v"), idKey));
        Expression constStruct = new CreateNamedStruct(new StringLiteral("v"), new IntegerLiteral(0));
        Expression outerWidenedStruct = new CreateNamedStruct(new StringLiteral("v"), nNullable);

        // Case 1: Lambda body narrower than alignedItemType (constStruct vs widenedArr) -> body cast widened.
        ArrayItemReference c1Left = new ArrayItemReference("a", widenedArr);
        ArrayItemReference c1Right = new ArrayItemReference("b", keyArr);
        Lambda c1Lambda = new Lambda(ImmutableList.of("a", "b"), constStruct, ImmutableList.of(c1Left, c1Right));
        Alias c1Alias = new Alias(new ArraySortedMerge(c1Lambda, BooleanLiteral.TRUE), "sm_narrow_body");

        // Case 2: Lambda body wider than BOTH input arrays (captures outer stream-widened nNullable)
        // AND references ArrayItemSlot 'a' -> fixed-point loop widens both input arrays, updates
        // slotByExprId, and re-rewrites oldBody so 'a' refreshes to nullableV without a stale Cast.
        ArrayItemReference c2Left = new ArrayItemReference("a", keyArr);
        ArrayItemReference c2Right = new ArrayItemReference("b", keyArr);
        ArrayItemReference.ArrayItemSlot c2StaleA = new ArrayItemReference.ArrayItemSlot(
                c2Left.getExprId(), "a", requiredV, true);
        Lambda c2Lambda = new Lambda(ImmutableList.of("a", "b"),
                new If(BooleanLiteral.TRUE, outerWidenedStruct, c2StaleA),
                ImmutableList.of(c2Left, c2Right));
        Alias c2Alias = new Alias(new ArraySortedMerge(c2Lambda, BooleanLiteral.TRUE), "sm_wider_body");

        // Case 3: Orthogonal fields widened (array widens field 'a', lambda body widens field 'b').
        StructType bothNullable = new StructType(ImmutableList.of(
                new StructField("a", IntegerType.INSTANCE, true, ""),
                new StructField("b", IntegerType.INSTANCE, true, "")));
        Expression arrWidensA = new Array(new CreateNamedStruct(
                new StringLiteral("a"), nNullable, new StringLiteral("b"), idKey));
        Expression arrNeither = new Array(new CreateNamedStruct(
                new StringLiteral("a"), idKey, new StringLiteral("b"), idKey));
        Expression bodyWidensB = new CreateNamedStruct(
                new StringLiteral("a"), idKey, new StringLiteral("b"), mNullable);
        ArrayItemReference c3Left = new ArrayItemReference("a", arrWidensA);
        ArrayItemReference c3Right = new ArrayItemReference("b", arrNeither);
        Lambda c3Lambda = new Lambda(ImmutableList.of("a", "b"), bodyWidensB, ImmutableList.of(c3Left, c3Right));
        Alias c3Alias = new Alias(new ArraySortedMerge(c3Lambda, BooleanLiteral.TRUE), "sm_orthogonal");

        // Case 4: VARCHAR(10) vs STRING inside nested ARRAY<STRUCT<id, arr:ARRAY<...>>> (array & CaseWhen body).
        StructType varcharArrStruct = new StructType(ImmutableList.of(
                new StructField("id", IntegerType.INSTANCE, false, ""),
                new StructField("arr", ArrayType.of(VarcharType.createVarcharType(10)), true, "")));
        StructType stringArrStruct = new StructType(ImmutableList.of(
                new StructField("id", IntegerType.INSTANCE, false, ""),
                new StructField("arr", ArrayType.of(StringType.INSTANCE), true, "")));
        SlotReference strArrSlot = new SlotReference("str_s", stringArrStruct, false);
        SlotReference vcArrSlot = new SlotReference("vc_s", varcharArrStruct, false);
        LogicalEmptyRelation leafWithStrings = new LogicalEmptyRelation(
                new RelationId(316), ImmutableList.of(idKey, nNullable, mNullable, strArrSlot, vcArrSlot));

        ArrayItemReference c4Left = new ArrayItemReference("a", new Array(strArrSlot));
        ArrayItemReference c4Right = new ArrayItemReference("b", new Array(vcArrSlot));
        Lambda c4Lambda = new Lambda(ImmutableList.of("a", "b"), vcArrSlot, ImmutableList.of(c4Left, c4Right));
        Alias c4Alias = new Alias(new ArraySortedMerge(c4Lambda, BooleanLiteral.TRUE), "sm_vc_vs_str");

        ArrayItemReference c5Left = new ArrayItemReference("a", new Array(vcArrSlot));
        ArrayItemReference c5Right = new ArrayItemReference("b", new Array(vcArrSlot));
        CaseWhen caseVcStr = new CaseWhen(
                ImmutableList.of(new WhenClause(BooleanLiteral.TRUE, vcArrSlot)), strArrSlot);
        Lambda c5Lambda = new Lambda(ImmutableList.of("a", "b"), caseVcStr, ImmutableList.of(c5Left, c5Right));
        Alias c5Alias = new Alias(new ArraySortedMerge(c5Lambda, BooleanLiteral.TRUE), "sm_case_vc_str");

        LogicalProject<?> project = new LogicalProject<>(
                ImmutableList.of(c1Alias, c2Alias, c3Alias, c4Alias, c5Alias), leafWithStrings);
        LogicalProject<?> refreshed = Assertions.assertInstanceOf(
                LogicalProject.class, IvmCompositeTypeRefresher.refresh(project));

        ArraySortedMerge m1 = Assertions.assertInstanceOf(
                ArraySortedMerge.class, ((Alias) refreshed.getProjects().get(0)).child());
        Lambda l1 = Assertions.assertInstanceOf(Lambda.class, m1.child(0));
        Assertions.assertEquals(nullableVArr, ((ArrayItemReference) l1.child(1)).child(0).getDataType());
        Assertions.assertEquals(nullableVArr, ((ArrayItemReference) l1.child(2)).child(0).getDataType());
        Assertions.assertEquals(nullableV, l1.getRetType());
        Assertions.assertInstanceOf(Cast.class, l1.getLambdaFunction());
        Assertions.assertDoesNotThrow(m1::checkLegalityAfterRewrite);

        ArraySortedMerge m2 = Assertions.assertInstanceOf(
                ArraySortedMerge.class, ((Alias) refreshed.getProjects().get(1)).child());
        Lambda l2 = Assertions.assertInstanceOf(Lambda.class, m2.child(0));
        Assertions.assertEquals(nullableVArr, ((ArrayItemReference) l2.child(1)).child(0).getDataType());
        Assertions.assertEquals(nullableVArr, ((ArrayItemReference) l2.child(2)).child(0).getDataType());
        Assertions.assertEquals(nullableV, l2.getRetType());
        If l2If = Assertions.assertInstanceOf(If.class, l2.getLambdaFunction());
        ArrayItemReference.ArrayItemSlot refreshedA = Assertions.assertInstanceOf(
                ArrayItemReference.ArrayItemSlot.class, l2If.child(2));
        Assertions.assertEquals(nullableV, refreshedA.getDataType(),
                "fixed-point loop must refresh ArrayItemSlot 'a' inside re-rewritten lambda body");
        Assertions.assertDoesNotThrow(m2::checkLegalityAfterRewrite);

        ArraySortedMerge m3 = Assertions.assertInstanceOf(
                ArraySortedMerge.class, ((Alias) refreshed.getProjects().get(2)).child());
        Lambda l3 = Assertions.assertInstanceOf(Lambda.class, m3.child(0));
        Assertions.assertEquals(ArrayType.of(bothNullable),
                ((ArrayItemReference) l3.child(1)).child(0).getDataType());
        Expression l3RightArr = ((ArrayItemReference) l3.child(2)).child(0);
        Assertions.assertEquals(ArrayType.of(bothNullable), l3RightArr.getDataType());
        Cast l3RightCast = Assertions.assertInstanceOf(Cast.class, l3RightArr);
        Assertions.assertFalse(l3RightCast.child() instanceof Cast,
                "orthogonal multi-iteration widening must emit a single Cast, not Cast(Cast(...))");
        Assertions.assertEquals(bothNullable, l3.getRetType());
        Assertions.assertDoesNotThrow(m3::checkLegalityAfterRewrite);

        ArraySortedMerge m4 = Assertions.assertInstanceOf(
                ArraySortedMerge.class, ((Alias) refreshed.getProjects().get(3)).child());
        Lambda l4 = Assertions.assertInstanceOf(Lambda.class, m4.child(0));
        Assertions.assertEquals(ArrayType.of(stringArrStruct),
                ((ArrayItemReference) l4.child(1)).child(0).getDataType());
        Assertions.assertEquals(ArrayType.of(stringArrStruct),
                ((ArrayItemReference) l4.child(2)).child(0).getDataType());
        Assertions.assertEquals(stringArrStruct, l4.getRetType());
        Assertions.assertDoesNotThrow(m4::checkLegalityAfterRewrite);

        ArraySortedMerge m5 = Assertions.assertInstanceOf(
                ArraySortedMerge.class, ((Alias) refreshed.getProjects().get(4)).child());
        Lambda l5 = Assertions.assertInstanceOf(Lambda.class, m5.child(0));
        CaseWhen l5Case = Assertions.assertInstanceOf(CaseWhen.class, l5.getLambdaFunction());
        Assertions.assertEquals(stringArrStruct, l5Case.getWhenClauses().get(0).getResult().getDataType());
        Assertions.assertEquals(stringArrStruct, l5Case.getDataType());
        Assertions.assertEquals(ArrayType.of(stringArrStruct),
                ((ArrayItemReference) l5.child(1)).child(0).getDataType());
        Assertions.assertEquals(ArrayType.of(stringArrStruct),
                ((ArrayItemReference) l5.child(2)).child(0).getDataType());
        Assertions.assertDoesNotThrow(m5::checkLegalityAfterRewrite);

        // Validate every Cast actually emitted across m1..m5 passes FE CheckCast.
        for (Expression mergeExpr : ImmutableList.of(m1, m2, m3, m4, m5)) {
            for (Object castObj : mergeExpr.collect(Cast.class::isInstance)) {
                Cast emitted = (Cast) castObj;
                Assertions.assertTrue(CheckCast.check(emitted.child().getDataType(), emitted.getDataType(), true),
                        "emitted cast failed CheckCast: " + emitted);
            }
        }
    }

    @Test
    void testLambdaArrayItemSlotWidensCompositeType() {
        StructType requiredStruct = structOf("k", IntegerType.INSTANCE, false);
        StructType nullableStruct = structOf("k", IntegerType.INSTANCE, true);

        SlotReference kNullable = new SlotReference("k", IntegerType.INSTANCE, true);
        LogicalEmptyRelation leaf = new LogicalEmptyRelation(new RelationId(313), ImmutableList.of(kNullable));
        Alias childArrAlias = new Alias(new Array(new CreateNamedStruct(new StringLiteral("k"), kNullable)), "src_arr");
        LogicalProject<?> childProject = new LogicalProject<>(ImmutableList.of(childArrAlias), leaf);

        // Pass a stale ARRAY<STRUCT<k:INT NOT NULL>> slot into ArrayItemReference to gate ref.child(0) rewriting.
        SlotReference staleArrSlot = new SlotReference(childArrAlias.getExprId(), "src_arr",
                ArrayType.of(requiredStruct), false, ImmutableList.of());
        ArrayItemReference itemRef = new ArrayItemReference("x", staleArrSlot);
        ArrayItemReference.ArrayItemSlot staleItemSlot = new ArrayItemReference.ArrayItemSlot(
                itemRef.getExprId(), "x", requiredStruct, true);
        Lambda lambda = new Lambda(ImmutableList.of("x"), staleItemSlot, ImmutableList.of(itemRef));
        ArrayMap arrayMap = new ArrayMap(lambda);

        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(new Alias(arrayMap, "arr")), childProject);
        LogicalProject<?> refreshed = Assertions.assertInstanceOf(
                LogicalProject.class, IvmCompositeTypeRefresher.refresh(project));
        ArrayMap refreshedMap = Assertions.assertInstanceOf(
                ArrayMap.class, ((Alias) refreshed.getProjects().get(0)).child());
        Assertions.assertEquals(ArrayType.of(nullableStruct), refreshedMap.getDataType());
        Lambda refreshedLambda = Assertions.assertInstanceOf(Lambda.class, refreshedMap.child(0));
        Assertions.assertEquals(ArrayType.of(nullableStruct),
                ((ArrayItemReference) refreshedLambda.child(1)).child(0).getDataType());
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

        // No-op Cast whose target only differed by non-null struct field is eliminated;
        // TryCast on a non-null child must preserve top-level nullability via Nullable(...) so
        // enclosing named_struct fields do not turn non-null against nullable BE column writers.
        StructType nullableInt = structOf("lo", IntegerType.INSTANCE, true);
        StructType requiredInt = structOf("lo", IntegerType.INSTANCE, false);
        SlotReference nonNullSlot = new SlotReference("s", nullableInt, false);
        SlotReference nullableSlot = new SlotReference("sn", nullableInt, true);
        Assertions.assertSame(nonNullSlot,
                IvmCompositeTypeRefresher.relaxCompositeCasts(new Cast(nonNullSlot, requiredInt)));
        Expression relaxedTryCast = IvmCompositeTypeRefresher.relaxCompositeCasts(
                new TryCast(nonNullSlot, requiredInt));
        Nullable wrappedNullable = Assertions.assertInstanceOf(Nullable.class, relaxedTryCast);
        Assertions.assertSame(nonNullSlot, wrappedNullable.child());
        Assertions.assertTrue(wrappedNullable.nullable());
        Assertions.assertSame(nullableSlot,
                IvmCompositeTypeRefresher.relaxCompositeCasts(new TryCast(nullableSlot, requiredInt)));

        // Verify enclosing CreateNamedStruct keeps field 'x' nullable when TryCast is eliminated.
        Expression nestedStructExpr = new CreateNamedStruct(
                new StringLiteral("x"), new TryCast(nonNullSlot, nullableInt));
        Expression refreshedNestedStruct = IvmCompositeTypeRefresher.relaxCompositeCasts(nestedStructExpr);
        StructType outerType = Assertions.assertInstanceOf(StructType.class, refreshedNestedStruct.getDataType());
        Assertions.assertTrue(outerType.getField("x").isNullable());
    }
}
