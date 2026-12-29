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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SessionVarGuardExpr;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.TryCast;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MurmurHash3128;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Repeat.RepeatType;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

class IvmPlanSignGeneratorTest extends IvmDeltaTestBase {

    @Test
    void testSamePlanSignatureStableAcrossNormalizeRuns() {
        IvmPlanSignature signature1 = signatureForPlan(buildScanProject(buildMowScan(1, "t")));
        IvmPlanSignature signature2 = signatureForPlan(buildScanProject(buildMowScan(1, "t")));

        Assertions.assertEquals(signature1.getSha256(), signature2.getSha256());
        String canonical = signature1.getCanonicalString();
        Assertions.assertTrue(canonical.startsWith("TABLE_SINK:\n"));
        Assertions.assertFalse(canonical.contains("#"), "canonical string should not contain ExprId text");
        Assertions.assertFalse(canonical.contains("PROJECT["), "canonical string should not contain PROJECT nodes");
        Assertions.assertFalse(canonical.contains("SCAN["), "canonical string should not contain SCAN nodes");
        Assertions.assertFalse(canonical.contains("explicit="));
        Assertions.assertFalse(canonical.contains("nullable="));
        Assertions.assertFalse(canonical.contains("keysType="));

        // Single eligible key directly becomes row-id and should not emit ROW_ID_HASH_DEF.
        LogicalOlapScan singleKeyScan = buildMowScan(1, "t");
        IvmPlanSignature singleKeySig = signatureForSinkChild(
                buildRowIdProject(singleKeyScan, ImmutableList.of(singleKeyScan.getOutput().get(0))));
        Assertions.assertFalse(singleKeySig.getCanonicalString().contains("ROW_ID_HASH_DEF"),
                "single eligible key should not emit ROW_ID_HASH_DEF");
    }

    @Test
    void testFilterAndSubQueryAliasDoNotChangeSignature() {
        LogicalOlapScan scan1 = buildMowScan(1, "t");
        IvmPlanSignature base = signatureForPlan(buildScanProject(scan1));

        LogicalOlapScan scan2 = buildMowScan(1, "t");
        LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(
                ImmutableSet.of(new LessThan(new IntegerLiteral(0), scan2.getOutput().get(0))), scan2);
        LogicalSubQueryAlias<?> alias = new LogicalSubQueryAlias<>("sub_a",
                new LogicalSubQueryAlias<>("sub_b", filter));
        IvmPlanSignature withFilterAndAlias = signatureForPlan(buildScanProject(alias));

        Assertions.assertEquals(base.getSha256(), withFilterAndAlias.getSha256());
    }

    @Test
    void testPassthroughAndRenamedNonKeyProjectsDoNotChangeSignature() {
        LogicalOlapScan scan = buildMowScan(1, "t");
        LogicalProject<?> normalizedProject = buildRowIdProject(scan,
                ImmutableList.of(scan.getOutput().get(0), scan.getOutput().get(1)));
        IvmPlanSignature baseSignature = signatureForSinkChild(normalizedProject);

        Slot rowIdSlot = normalizedProject.getOutput().get(0);
        Slot idSlot = normalizedProject.getOutput().get(1);
        Slot nameSlot = normalizedProject.getOutput().get(2);
        LogicalProject<?> extraProject = new LogicalProject<>(ImmutableList.<NamedExpression>builder()
                .add(new Alias(rowIdSlot, Column.IVM_ROW_ID_COL))
                .add(new Alias(new Add(idSlot, new IntegerLiteral(1)), "id_computed"))
                .add(new Alias(nameSlot, "name_renamed"))
                .build(), normalizedProject);

        // Bind to the same target MV schema: intermediate projects over non-key columns must not change signature.
        IvmPlanSignature extraSignature = signatureForSinkChild(extraProject,
                normalizedProject.getOutput(), ImmutableSet.of(Column.IVM_ROW_ID_COL));
        Assertions.assertEquals(baseSignature.getSha256(), extraSignature.getSha256());
    }

    @Test
    void testOlapTableSinkUsesTargetColumnNamesTypesAndIgnoresPartitions() {
        LogicalOlapScan scan = buildMowScan(1, "t");
        LogicalProject<?> project = buildRowIdProject(scan, scan.getOutput().subList(0, 2));

        List<Slot> baseTargets = ImmutableList.of(
                new SlotReference(Column.IVM_ROW_ID_COL, project.getOutput().get(0).getDataType(), false),
                new SlotReference("id", IntegerType.INSTANCE, false),
                new SlotReference("name", VarcharType.SYSTEM_DEFAULT, true));
        List<Slot> bigintIdTargets = ImmutableList.of(
                new SlotReference(Column.IVM_ROW_ID_COL, project.getOutput().get(0).getDataType(), false),
                new SlotReference("id", BigIntType.INSTANCE, false),
                new SlotReference("name", VarcharType.SYSTEM_DEFAULT, true));
        List<Slot> renamedIdTargets = ImmutableList.of(
                new SlotReference(Column.IVM_ROW_ID_COL, project.getOutput().get(0).getDataType(), false),
                new SlotReference("renamed_id", IntegerType.INSTANCE, false),
                new SlotReference("name", VarcharType.SYSTEM_DEFAULT, true));

        IvmPlanSignature sigP1 = signatureForSinkChild(project, baseTargets,
                ImmutableSet.of(Column.IVM_ROW_ID_COL), ImmutableList.of(1L));
        IvmPlanSignature sigP2 = signatureForSinkChild(project, baseTargets,
                ImmutableSet.of(Column.IVM_ROW_ID_COL), ImmutableList.of(2L));
        IvmPlanSignature sigBigInt = signatureForSinkChild(project, bigintIdTargets,
                ImmutableSet.of(Column.IVM_ROW_ID_COL), ImmutableList.of(1L));
        IvmPlanSignature sigRenamed = signatureForSinkChild(project, renamedIdTargets,
                ImmutableSet.of(Column.IVM_ROW_ID_COL), ImmutableList.of(1L));

        Assertions.assertEquals(sigP1.getSha256(), sigP2.getSha256());
        Assertions.assertNotEquals(sigP1.getSha256(), sigBigInt.getSha256());
        Assertions.assertNotEquals(sigP1.getSha256(), sigRenamed.getSha256());
    }

    @Test
    void testExtraTrailingSinkOutputsChangeSignatureInsteadOfThrowing() {
        LogicalOlapScan scan = buildMowScan(1, "t");
        LogicalProject<?> baseProject = buildRowIdProject(scan, ImmutableList.of(scan.getOutput().get(0)));
        List<Slot> targets = baseProject.getOutput();
        IvmPlanSignature baseSig = signatureForSinkChild(baseProject, targets,
                ImmutableSet.of(Column.IVM_ROW_ID_COL));

        LogicalProject<?> extendedProject = new LogicalProject<>(ImmutableList.<NamedExpression>builder()
                .addAll(baseProject.getOutput())
                .add(new Alias(new IntegerLiteral(0), "__DORIS_IVM_AGG_0_COUNT_COL__"))
                .build(), baseProject);
        IvmPlanSignature extendedSig = signatureForSinkChild(extendedProject, targets,
                ImmutableSet.of(Column.IVM_ROW_ID_COL));

        Assertions.assertTrue(extendedSig.getCanonicalString().contains("EXTRA_OUTPUTS:\n"));
        Assertions.assertTrue(extendedSig.getCanonicalString().contains("__DORIS_IVM_AGG_0_COUNT_COL__"));
        Assertions.assertNotEquals(baseSig.getSha256(), extendedSig.getSha256());
    }

    @Test
    void testVisibleKeyAndFullKeysAreTracedAndSensitiveToCoercion() {
        LogicalOlapScan scan = buildMowScan(1, "t");
        LogicalProject<?> baseProject = buildRowIdProject(scan, ImmutableList.of(scan.getOutput().get(0)));
        Slot rowId = baseProject.getOutput().get(0);
        Slot id = baseProject.getOutput().get(1);
        Slot name = baseProject.getOutput().get(2);

        List<Slot> targets = ImmutableList.of(rowId, id, name);
        IvmPlanSignature directKeySig = signatureForSinkChild(baseProject, targets,
                ImmutableSet.of(Column.IVM_ROW_ID_COL, "id"));

        LogicalProject<?> coercedKeyProject = new LogicalProject<>(ImmutableList.<NamedExpression>of(
                rowId,
                new Alias(new Cast(id, BigIntType.INSTANCE), "id"),
                name), baseProject);
        IvmPlanSignature coercedKeySig = signatureForSinkChild(coercedKeyProject, targets,
                ImmutableSet.of(Column.IVM_ROW_ID_COL, "id"));

        Assertions.assertTrue(directKeySig.getCanonicalString().contains("  id = "));
        Assertions.assertNotEquals(directKeySig.getSha256(), coercedKeySig.getSha256());
    }

    @Test
    void testProjectRowIdExpressionOrderChangesSignature() {
        LogicalOlapScan scan1 = buildMowScan(1, "t");
        IvmPlanSignature idName = signatureForSinkChild(buildRowIdProject(scan1,
                ImmutableList.of(scan1.getOutput().get(0), scan1.getOutput().get(1))));

        LogicalOlapScan scan2 = buildMowScan(1, "t");
        IvmPlanSignature nameId = signatureForSinkChild(buildRowIdProject(scan2,
                ImmutableList.of(scan2.getOutput().get(1), scan2.getOutput().get(0))));

        Assertions.assertTrue(idName.getCanonicalString().contains("ROW_ID_HASH_DEF:\n"));
        Assertions.assertTrue(idName.getCanonicalString().contains("ROW_ID_HASH("));
        Assertions.assertNotEquals(idName.getSha256(), nameId.getSha256());
    }

    @Test
    void testJoinOrderAssociativityAndOuterJoinTypesChangeSignature() {
        LogicalJoin<?, ?> innerAB = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), buildMowScan(1, "a"), buildMowScan(2, "b"), JoinReorderContext.EMPTY);
        LogicalJoin<?, ?> innerBA = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), buildMowScan(2, "b"), buildMowScan(1, "a"), JoinReorderContext.EMPTY);
        LogicalJoin<?, ?> lojAB = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(), buildMowScan(1, "a"), buildMowScan(2, "b"), JoinReorderContext.EMPTY);
        LogicalJoin<?, ?> rojAB = new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN,
                ImmutableList.of(), buildMowScan(1, "a"), buildMowScan(2, "b"), JoinReorderContext.EMPTY);
        LogicalJoin<?, ?> fojAB = new LogicalJoin<>(JoinType.FULL_OUTER_JOIN,
                ImmutableList.of(), buildMowScan(1, "a"), buildMowScan(2, "b"), JoinReorderContext.EMPTY);
        LogicalJoin<?, ?> rojBA = new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN,
                ImmutableList.of(), buildMowScan(2, "b"), buildMowScan(1, "a"), JoinReorderContext.EMPTY);

        Set<String> hashes = ImmutableSet.of(
                signatureForPlan(buildScanProject(innerAB)).getSha256(),
                signatureForPlan(buildScanProject(innerBA)).getSha256(),
                signatureForPlan(buildScanProject(lojAB)).getSha256(),
                signatureForPlan(buildScanProject(rojAB)).getSha256(),
                signatureForPlan(buildScanProject(fojAB)).getSha256(),
                signatureForPlan(buildScanProject(rojBA)).getSha256());
        Assertions.assertEquals(6, hashes.size());

        // Associativity: (a JOIN b) JOIN c vs a JOIN (b JOIN c)
        LogicalJoin<?, ?> leftDeep = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                        buildMowScan(1, "a"), buildMowScan(2, "b"), JoinReorderContext.EMPTY),
                buildMowScan(3, "c"), JoinReorderContext.EMPTY);
        LogicalJoin<?, ?> rightDeep = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                buildMowScan(1, "a"),
                new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                        buildMowScan(2, "b"), buildMowScan(3, "c"), JoinReorderContext.EMPTY),
                JoinReorderContext.EMPTY);
        Assertions.assertNotEquals(
                signatureForPlan(buildScanProject(leftDeep)).getSha256(),
                signatureForPlan(buildScanProject(rightDeep)).getSha256());
    }

    @Test
    void testJoinPredicateDoesNotChangeSignature() {
        LogicalOlapScan scanA1 = buildMowScan(1, "a");
        LogicalOlapScan scanB1 = buildMowScan(2, "b");
        LogicalJoin<?, ?> idJoin = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(scanA1.getOutput().get(0), scanB1.getOutput().get(0))),
                scanA1, scanB1, JoinReorderContext.EMPTY);

        LogicalOlapScan scanA2 = buildMowScan(1, "a");
        LogicalOlapScan scanB2 = buildMowScan(2, "b");
        LogicalJoin<?, ?> nameJoin = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(scanA2.getOutput().get(1), scanB2.getOutput().get(1))),
                scanA2, scanB2, JoinReorderContext.EMPTY);

        Assertions.assertEquals(
                signatureForPlan(buildScanProject(idJoin)).getSha256(),
                signatureForPlan(buildScanProject(nameJoin)).getSha256());
    }

    @Test
    void testUnionArmOrderAndNesting() {
        LogicalUnion unionAB = buildUnionAll(buildMowScan(1, "a"), buildMowScan(2, "b"));
        LogicalUnion unionBA = buildUnionAll(buildMowScan(2, "b"), buildMowScan(1, "a"));
        IvmPlanSignature sigAB = signatureForPlan(buildScanProject(unionAB));
        IvmPlanSignature sigBA = signatureForPlan(buildScanProject(unionBA));

        Assertions.assertTrue(sigAB.getCanonicalString().contains("UNION_ALL("));
        Assertions.assertNotEquals(sigAB.getSha256(), sigBA.getSha256());

        // Non-aggregate nested UNION ALL has nested RowIdHash(0, ...) so it must differ from flat 3-arm UNION ALL.
        LogicalUnion nestedNonAgg = buildUnionAll(
                buildUnionAll(buildMowScan(1, "a"), buildMowScan(2, "b")),
                buildMowScan(3, "c"));
        LogicalUnion flatNonAgg = buildUnionAll(
                buildMowScan(1, "a"), buildMowScan(2, "b"), buildMowScan(3, "c"));
        Assertions.assertNotEquals(
                signatureForPlan(buildScanProject(nestedNonAgg)).getSha256(),
                signatureForPlan(buildScanProject(flatNonAgg)).getSha256());

        // Under GROUP BY, directly nested UNION ALL has no RowIdHash in between and flattens identically.
        LogicalUnion nestedUnderAgg = buildUnionAll(
                buildUnionAll(buildMowScan(1, "a"), buildMowScan(2, "b")),
                buildMowScan(3, "c"));
        LogicalAggregate<?> aggNested = new LogicalAggregate<>(
                ImmutableList.of(nestedUnderAgg.getOutput().get(0)),
                ImmutableList.of(nestedUnderAgg.getOutput().get(0), new Alias(new Count(), "cnt")),
                nestedUnderAgg);

        LogicalUnion flatUnderAgg = buildUnionAll(
                buildMowScan(1, "a"), buildMowScan(2, "b"), buildMowScan(3, "c"));
        LogicalAggregate<?> aggFlat = new LogicalAggregate<>(
                ImmutableList.of(flatUnderAgg.getOutput().get(0)),
                ImmutableList.of(flatUnderAgg.getOutput().get(0), new Alias(new Count(), "cnt")),
                flatUnderAgg);

        Assertions.assertEquals(
                signatureForPlan(buildScanProject(aggNested)).getSha256(),
                signatureForPlan(buildScanProject(aggFlat)).getSha256());
    }

    @Test
    void testAggregateIgnoresJoinOrderBelowGroupByAndInlinesComputedGroupKey() {
        LogicalOlapScan a1 = buildMowScan(1, "a");
        LogicalOlapScan b1 = buildMowScan(2, "b");
        LogicalJoin<?, ?> joinAB = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                a1, b1, JoinReorderContext.EMPTY);
        Alias computed1 = new Alias(new Add(a1.getOutput().get(0), new IntegerLiteral(10)), "k_expr");
        LogicalProject<?> bottomProj1 = new LogicalProject<>(
                ImmutableList.of(computed1, b1.getOutput().get(0)), joinAB);
        LogicalAggregate<?> agg1 = new LogicalAggregate<>(
                ImmutableList.of(computed1.toSlot()),
                ImmutableList.of(computed1.toSlot(), new Alias(new Count(), "cnt")),
                bottomProj1);

        LogicalOlapScan a2 = buildMowScan(1, "a");
        LogicalOlapScan b2 = buildMowScan(2, "b");
        LogicalJoin<?, ?> joinBA = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                b2, a2, JoinReorderContext.EMPTY);
        // Split computed expression across two projects with different alias names.
        Alias midAlias = new Alias(a2.getOutput().get(0), "mid_a");
        LogicalProject<?> midProj = new LogicalProject<>(
                ImmutableList.of(midAlias, b2.getOutput().get(0)), joinBA);
        Alias computed2 = new Alias(new Add(midAlias.toSlot(), new IntegerLiteral(10)), "k_expr_renamed");
        LogicalProject<?> bottomProj2 = new LogicalProject<>(
                ImmutableList.of(computed2, b2.getOutput().get(0)), midProj);
        LogicalAggregate<?> agg2 = new LogicalAggregate<>(
                ImmutableList.of(computed2.toSlot()),
                ImmutableList.of(computed2.toSlot(), new Alias(new Count(), "cnt")),
                bottomProj2);

        Plan norm1 = normalizePlan(buildScanProject(agg1));
        Plan norm2 = normalizePlan(buildScanProject(agg2));
        // Both plans write to the same target MV schema, while the internal join order and alias names differ.
        IvmPlanSignature sig1 = signatureForSinkChild(norm1, norm1.getOutput(),
                ImmutableSet.of(Column.IVM_ROW_ID_COL));
        IvmPlanSignature sig2 = signatureForSinkChild(norm2, norm1.getOutput(),
                ImmutableSet.of(Column.IVM_ROW_ID_COL));
        Assertions.assertEquals(sig1.getSha256(), sig2.getSha256());
        Assertions.assertFalse(sig1.getCanonicalString().contains("mid_a"));
        Assertions.assertFalse(sig2.getCanonicalString().contains("k_expr_renamed"));
    }

    @Test
    void testRepeatGroupingIdCapturesGroupingSets() {
        IvmPlanSignature sig1 = buildRepeatAggSignature(false);
        IvmPlanSignature sig2 = buildRepeatAggSignature(true);

        Assertions.assertTrue(sig1.getCanonicalString().contains("GROUPING_ID["));
        Assertions.assertNotEquals(sig1.getSha256(), sig2.getSha256());
    }

    private IvmPlanSignature buildRepeatAggSignature(boolean reverseOrder) {
        LogicalOlapScan scan = buildMowScan(1, "t");
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        SlotReference groupingId = new SlotReference(StatementScopeIdGenerator.newExprId(),
                "GROUPING_ID", BigIntType.INSTANCE, false, ImmutableList.of());
        List<List<Expression>> groupingSets = reverseOrder
                ? ImmutableList.of(ImmutableList.of(), ImmutableList.of(idSlot), ImmutableList.of(idSlot, nameSlot))
                : ImmutableList.of(ImmutableList.of(idSlot, nameSlot), ImmutableList.of(idSlot), ImmutableList.of());
        LogicalRepeat<LogicalOlapScan> repeat = new LogicalRepeat<>(
                groupingSets,
                ImmutableList.of(idSlot, nameSlot),
                groupingId,
                ImmutableList.of(0L, 1L, 3L),
                RepeatType.GROUPING_SETS,
                scan);
        LogicalAggregate<?> agg = new LogicalAggregate<>(
                ImmutableList.of(idSlot, nameSlot, groupingId),
                ImmutableList.of(idSlot, nameSlot, groupingId, new Alias(new Count(), "cnt")),
                repeat);
        return signatureForPlan(buildScanProject(agg));
    }

    @Test
    void testCastVsTryCastAndExpressionCanonicalization() {
        LogicalOlapScan scan = buildMowScan(1, "t");
        Slot slot = scan.getOutput().get(0);
        IvmPlanSignGenerator generator = new IvmPlanSignGenerator();

        String cast = generator.canonicalExpression(new Cast(slot, IntegerType.INSTANCE, true));
        String tryCast = generator.canonicalExpression(new TryCast(slot, IntegerType.INSTANCE, true));
        Assertions.assertNotEquals(cast, tryCast);
        Assertions.assertTrue(cast.contains("CAST[Cast->INT]("));
        Assertions.assertTrue(tryCast.contains("CAST[TryCast->INT]("));
        Assertions.assertFalse(cast.contains("explicit="));
        Assertions.assertFalse(cast.contains("sql="));

        // Alias names must not leak.
        String aliasA = generator.canonicalExpression(new Alias(slot, "alias_a"));
        String aliasB = generator.canonicalExpression(new Alias(slot, "alias_b"));
        Assertions.assertEquals(aliasA, aliasB);
        Assertions.assertFalse(aliasA.contains("alias_a"));

        // Truncating VARCHAR(2) cast must NOT be folded into ROW_ID_HASH.
        MurmurHash3128 truncatingHash = new MurmurHash3128(ImmutableList.of(
                new Nvl(new Cast(slot, VarcharType.createVarcharType(2)), new VarcharLiteral("")),
                new Cast(new IsNull(slot), VarcharType.SYSTEM_DEFAULT)));
        String truncatingCanonical = generator.canonicalExpression(truncatingHash);
        Assertions.assertFalse(truncatingCanonical.contains("ROW_ID_HASH("),
                "truncating VARCHAR(2) cast must not be folded into ROW_ID_HASH");

        // SessionVarGuardExpr preserves session vars.
        String guard1 = generator.canonicalExpression(
                new SessionVarGuardExpr(slot, ImmutableMap.of("enable_decimal256", "true")));
        String guard2 = generator.canonicalExpression(
                new SessionVarGuardExpr(slot, ImmutableMap.of("enable_decimal256", "false")));
        Assertions.assertNotEquals(guard1, guard2);

        // Match preserves analyzer.
        String match1 = generator.canonicalExpression(new MatchAny(slot, new VarcharLiteral("abc"), "english"));
        String match2 = generator.canonicalExpression(new MatchAny(slot, new VarcharLiteral("abc"), "chinese"));
        Assertions.assertNotEquals(match1, match2);
    }

    @Test
    void testLambdaExpressionInKeyResolvesWithoutCrashingAndIsAlphaInvariant() {
        LogicalOlapScan scan = buildMowScan(1, "t");
        SlotReference arrSlot = new SlotReference(StatementScopeIdGenerator.newExprId(),
                "arr", ArrayType.of(IntegerType.INSTANCE), true, ImmutableList.of("test_db", "t"));
        LogicalProject<?> scanProj = new LogicalProject<>(ImmutableList.of(scan.getOutput().get(0), arrSlot), scan);

        ArrayItemReference itemX = new ArrayItemReference("x", arrSlot);
        Lambda lambdaX = new Lambda(ImmutableList.of("x"),
                new Add(itemX.toSlot(), new IntegerLiteral(1)), ImmutableList.of(itemX));
        ArrayItemReference itemY = new ArrayItemReference("y", arrSlot);
        Lambda lambdaY = new Lambda(ImmutableList.of("y"),
                new Add(itemY.toSlot(), new IntegerLiteral(1)), ImmutableList.of(itemY));

        IvmPlanSignGenerator generator = new IvmPlanSignGenerator();
        String sigX = generator.canonicalExpression(lambdaX);
        String sigY = generator.canonicalExpression(lambdaY);
        Assertions.assertEquals(sigX, sigY);
        Assertions.assertTrue(sigX.contains("LAMBDA_PARAM[index=0]"));
        Assertions.assertFalse(sigX.contains("name=x"));
        Assertions.assertFalse(sigY.contains("name=y"));
        Assertions.assertNotNull(scanProj);
    }

    @Test
    void testSelfReferencingExprIdDoesNotInfiniteLoop() {
        LogicalOlapScan scan = buildMowScan(1, "t");
        Slot idSlot = scan.getOutput().get(0);
        Alias rowIdAlias = new Alias(idSlot, Column.IVM_ROW_ID_COL);
        LogicalProject<?> baseProject = new LogicalProject<>(ImmutableList.of(rowIdAlias, idSlot), scan);

        // Upper project reuses rowIdAlias's ExprId to wrap itself in a Cast.
        Alias selfWrapped = new Alias(rowIdAlias.getExprId(),
                ImmutableList.of(new Cast(rowIdAlias.toSlot(), BigIntType.INSTANCE)),
                Column.IVM_ROW_ID_COL, ImmutableList.of(), false);
        LogicalProject<?> upperProject = new LogicalProject<>(ImmutableList.of(selfWrapped, idSlot), baseProject);

        IvmPlanSignature signature = signatureForSinkChild(upperProject);
        Assertions.assertTrue(signature.getCanonicalString().contains("CAST[Cast->BIGINT]("));
        Assertions.assertTrue(signature.getCanonicalString().contains("test_db.t.id"));
    }

    @Test
    void testDeepThirtyWayJoinStaysLinear() {
        Plan current = buildMowScan(1, "t0");
        for (int i = 1; i < 30; i++) {
            current = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                    current, buildMowScan(i + 1L, "t" + i), JoinReorderContext.EMPTY);
        }
        IvmPlanSignature signature = signatureForPlan(buildScanProject(current));
        Assertions.assertTrue(signature.getCanonicalString().contains("ROW_ID_HASH_DEF:\n"));
        Assertions.assertTrue(signature.getCanonicalString().length() < 20_000,
                "30-way join canonical signature should stay linear, got length="
                        + signature.getCanonicalString().length());
    }

    @Test
    void testDeepDoublingExpressionDagUsesStructuralCseWithoutBlowup() {
        LogicalOlapScan scan = buildMowScan(1, "t");
        Slot currentSlot = scan.getOutput().get(0);
        Plan currentPlan = scan;
        for (int i = 0; i < 25; i++) {
            Alias doubled = new Alias(new Add(currentSlot, currentSlot), "d_" + i);
            currentPlan = new LogicalProject<>(ImmutableList.of(doubled), currentPlan);
            currentSlot = doubled.toSlot();
        }
        Alias rowId = new Alias(currentSlot, Column.IVM_ROW_ID_COL);
        LogicalProject<?> top = new LogicalProject<>(ImmutableList.of(rowId), currentPlan);

        IvmPlanSignature signature = signatureForSinkChild(top);
        Assertions.assertTrue(signature.getCanonicalString().contains("SHARED:\n"));
        Assertions.assertTrue(signature.getCanonicalString().contains("REF($"));
        Assertions.assertTrue(signature.getCanonicalString().length() < 20_000,
                "25-level doubling DAG should be bounded by structural CSE, got length="
                        + signature.getCanonicalString().length());
    }

    @Test
    void testRowStoreHiddenColumnDoesNotChangeLayoutSignature() {
        LogicalOlapScan scan = buildMowScan(101L, "t_row_store");
        LogicalProject<?> project = buildRowIdProject(scan, ImmutableList.of(scan.getOutput().get(0)));
        NamedExpression deleteSign = new Alias(new IntegerLiteral(0), Column.DELETE_SIGN);
        NamedExpression rowStore = new Alias(new StringLiteral(""), Column.ROW_STORE_COL);

        IvmPlanSignature sigWithoutRowStore = signatureForSinkOutputs(project, ImmutableList.of(deleteSign));
        // ALTER TABLE ... SET ('store_row_column' = 'true') appends the row-store column after
        // the existing hidden columns.
        IvmPlanSignature sigTrailingRowStore = signatureForSinkOutputs(project,
                ImmutableList.of(deleteSign, rowStore));
        // CREATE with store_row_column places the row-store column before later hidden columns, so
        // the generator must keep matching the columns that follow it.
        IvmPlanSignature sigMiddleRowStore = signatureForSinkOutputs(project,
                ImmutableList.of(rowStore, deleteSign));

        Assertions.assertEquals(sigWithoutRowStore.getSha256(), sigTrailingRowStore.getSha256());
        Assertions.assertEquals(sigWithoutRowStore.getSha256(), sigMiddleRowStore.getSha256());
        Assertions.assertTrue(sigMiddleRowStore.getCanonicalString().contains(Column.DELETE_SIGN));
        Assertions.assertFalse(sigTrailingRowStore.getCanonicalString().contains(Column.ROW_STORE_COL));
        Assertions.assertFalse(sigMiddleRowStore.getCanonicalString().contains(Column.ROW_STORE_COL));
    }

    /** Signs a sink whose child and target columns are {@code project}'s outputs plus {@code extras}. */
    private IvmPlanSignature signatureForSinkOutputs(LogicalProject<?> project, List<NamedExpression> extras) {
        ImmutableList.Builder<NamedExpression> exprs = ImmutableList.<NamedExpression>builder()
                .addAll(project.getOutput());
        ImmutableList.Builder<Slot> targetSlots = ImmutableList.<Slot>builder()
                .addAll(project.getOutput());
        for (NamedExpression extra : extras) {
            exprs.add(extra);
            targetSlots.add(new SlotReference(StatementScopeIdGenerator.newExprId(), extra.getName(),
                    extra.getDataType(), false, ImmutableList.of()));
        }
        return signatureForSinkChild(new LogicalProject<>(exprs.build(), project), targetSlots.build(),
                ImmutableSet.of(Column.IVM_ROW_ID_COL));
    }

    private Plan normalizePlan(Plan queryPlan) {
        ConnectContext ctx = newConnectContext();
        JobContext jobContext = newJobContextForRoot(queryPlan, ctx);
        return new IvmNormalizeUniqKeysMTMV().normalize(queryPlan, jobContext);
    }

    private IvmPlanSignature signatureForPlan(Plan queryPlan) {
        return signatureForSinkChild(normalizePlan(queryPlan));
    }

    private IvmPlanSignature signatureForSinkChild(Plan child) {
        return signatureForSinkChild(child, child.getOutput(), ImmutableSet.of(Column.IVM_ROW_ID_COL));
    }

    private IvmPlanSignature signatureForSinkChild(Plan child, List<Slot> targetTableSlots, Set<String> keyColNames) {
        return signatureForSinkChild(child, targetTableSlots, keyColNames, ImmutableList.of());
    }

    private IvmPlanSignature signatureForSinkChild(Plan child, List<Slot> targetTableSlots, Set<String> keyColNames,
            List<Long> partitionIds) {
        OlapTable targetTable = Mockito.mock(OlapTable.class);
        List<Column> baseSchema = new ArrayList<>(targetTableSlots.size());
        for (Slot slot : targetTableSlots) {
            baseSchema.add(new Column(slot.getName(), Type.INT, keyColNames.contains(slot.getName()),
                    null, slot.nullable(), null, ""));
        }
        Mockito.when(targetTable.getName()).thenReturn("mv_test");
        Mockito.when(targetTable.getBaseSchema(true)).thenReturn(baseSchema);
        LogicalOlapTableSink<Plan> sink = new LogicalOlapTableSink<>(
                new Database(), targetTable, baseSchema, partitionIds,
                ImmutableList.copyOf(child.getOutput()), false, TPartialUpdateNewRowPolicy.APPEND,
                DMLCommandType.INSERT, child);
        Plan boundSink = sink.withChildAndUpdateOutput(child, ImmutableList.of(),
                ImmutableMap.of(), targetTableSlots);
        return new IvmPlanSignGenerator().generate(boundSink);
    }

    private LogicalProject<?> buildScanProject(Plan plan) {
        ImmutableList<NamedExpression> exprs = ImmutableList.copyOf(plan.getOutput());
        return new LogicalProject<>(exprs, plan);
    }

    private LogicalProject<?> buildRowIdProject(LogicalOlapScan scan, List<? extends Expression> rowIdArgs) {
        Alias rowIdAlias = new Alias(IvmUtil.buildRowIdHash(rowIdArgs), Column.IVM_ROW_ID_COL);
        ImmutableList<NamedExpression> exprs = ImmutableList.<NamedExpression>builder()
                .add(rowIdAlias)
                .addAll(scan.getOutput())
                .build();
        return new LogicalProject<>(exprs, scan);
    }

    private LogicalOlapScan buildMowScan(long tableId, String name) {
        OlapTable table = PlanConstructor.newOlapTable(tableId, name, 0, KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(true);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        return new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
    }

    private LogicalUnion buildUnionAll(Plan... children) {
        List<Slot> firstOutput = children[0].getOutput();
        ImmutableList.Builder<NamedExpression> outputs = ImmutableList.builder();
        for (Slot slot : firstOutput) {
            outputs.add(new SlotReference(StatementScopeIdGenerator.newExprId(),
                    slot.getName(), slot.getDataType(), slot.nullable(), ImmutableList.of()));
        }
        ImmutableList.Builder<List<SlotReference>> childrenOutputs = ImmutableList.builder();
        for (Plan child : children) {
            ImmutableList.Builder<SlotReference> childMapping = ImmutableList.builder();
            for (Slot slot : child.getOutput()) {
                childMapping.add((SlotReference) slot);
            }
            childrenOutputs.add(childMapping.build());
        }
        return new LogicalUnion(Qualifier.ALL, outputs.build(), childrenOutputs.build(),
                ImmutableList.of(), false, ImmutableList.copyOf(children));
    }
}
