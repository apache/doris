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

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.catalog.stream.StreamReadMode;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class IvmDeltaRewriteHelperTest extends IvmDeltaTestBase {

    private final IvmDeltaRewriteHelper helper = IvmDeltaRewriteHelper.INSTANCE;

    // ==================== isIncrementalDeltaScan ====================

    @Test
    void testIsIncrementalDeltaScan_regularScan_returnsFalse() {
        LogicalOlapScan scan = buildScan();
        Assertions.assertFalse(helper.isIncrementalDeltaScan(scan));
    }

    @Test
    void testIsIncrementalDeltaScan_streamScanNotIncremental_returnsFalse() {
        LogicalOlapTableStreamScan scan = buildDeltaScan().withReadMode(StreamReadMode.SNAPSHOT);
        Assertions.assertFalse(helper.isIncrementalDeltaScan(scan));
    }

    @Test
    void testIsIncrementalDeltaScan_streamScanIncremental_returnsTrue() {
        LogicalOlapTableStreamScan scan = buildDeltaScan();
        Assertions.assertTrue(helper.isIncrementalDeltaScan(scan));
    }

    @Test
    void testDetachAdaptProjectChainOnlyDetachesSequencePlaceholder() {
        LogicalEmptyRelation child = new LogicalEmptyRelation(new RelationId(101), ImmutableList.of());
        LogicalProject<?> commonHiddenProject = new LogicalProject<>(
                ImmutableList.of(new Alias(new BigIntLiteral(0L), Column.SEQUENCE_COL)), child);
        Assertions.assertEquals(1, helper.detachAdaptProjectChain(commonHiddenProject).second.size());

        LogicalProject<?> deleteSignProject = new LogicalProject<>(
                ImmutableList.of(new Alias(new BigIntLiteral(0L), Column.DELETE_SIGN)), child);
        Assertions.assertTrue(helper.detachAdaptProjectChain(deleteSignProject).second.isEmpty());

        LogicalProject<?> ivmHiddenProject = new LogicalProject<>(
                ImmutableList.of(new Alias(new BigIntLiteral(0L), Column.IVM_ROW_ID_COL)), child);
        Assertions.assertTrue(helper.detachAdaptProjectChain(ivmHiddenProject).second.isEmpty());
    }

    @Test
    void testRebindSinkOutputsMissingColumnThrows() {
        Slot rowStore = new SlotReference(Column.ROW_STORE_COL, IntegerType.INSTANCE, true);
        Assertions.assertThrows(AnalysisException.class,
                () -> helper.rebindSinkOutputs(ImmutableList.of(rowStore), ImmutableList.of(), "sink"));
    }

    // ==================== findSlotByName ====================

    @Test
    void testFindSlotByName_found() {
        List<Slot> slots = new ArrayList<>();
        Slot slot = new SlotReference("foundSlot", IntegerType.INSTANCE, true);
        slots.add(slot);

        Slot result = helper.findSlotByName(slots, "foundSlot");
        Assertions.assertSame(slot, result);
    }

    @Test
    void testFindSlotByName_notFound_throws() {
        List<Slot> slots = new ArrayList<>();
        Slot slot = new SlotReference("otherSlot", IntegerType.INSTANCE, true);
        slots.add(slot);

        Assertions.assertThrows(AnalysisException.class,
                () -> helper.findSlotByName(slots, "missingSlot"));
    }

    @Test
    void testFindSlotByName_findsColumnChangelogOpCol() {
        List<Slot> slots = new ArrayList<>();
        Slot opSlot = new SlotReference(Column.CHANGELOG_OP_COL, IntegerType.INSTANCE, true);
        slots.add(opSlot);

        Slot result = helper.findSlotByName(slots, Column.CHANGELOG_OP_COL);
        Assertions.assertSame(opSlot, result);
    }

    @Test
    void testRootNonDetGuardKeepsSequenceSlot() {
        Slot dmlFactor = new SlotReference(Column.IVM_DML_FACTOR_COL, IntegerType.INSTANCE, false);
        Slot sequence = new SlotReference(Column.SEQUENCE_COL, IntegerType.INSTANCE, false);
        Slot fallbackSlot = new SlotReference("__doris_ivm_old_mv_mx", IntegerType.INSTANCE, true);
        LogicalEmptyRelation source = new LogicalEmptyRelation(new RelationId(100),
                ImmutableList.of(fallbackSlot, dmlFactor, sequence));
        Map<String, Slot> fallbacks = ImmutableMap.of("mx", fallbackSlot);
        IvmDeltaRewriteResult guarded = helper.wrapDmlFactorWithRootNonDetGuard(
                new IvmDeltaRewriteResult(source, dmlFactor, sequence, 3,
                        ImmutableSet.of("__doris_ivm_agg_0_max_col__"), fallbacks));

        Assertions.assertNotEquals(dmlFactor, guarded.dmlFactorSlot);
        Assertions.assertEquals(sequence, guarded.sequenceSlot);
        Assertions.assertEquals(3, guarded.maxDeltaIndex);
        Assertions.assertEquals(ImmutableSet.of("__doris_ivm_agg_0_max_col__"), guarded.ownedHiddenStateNames);
        Assertions.assertEquals(fallbacks, guarded.oldMvDeleteFallbackSlots);
        Assertions.assertTrue(guarded.plan.toString().contains(
                IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX));
    }

    @Test
    void testCoerceToSinkColumnTypeRelaxesStructFieldNullability() {
        StructType nullableStruct = new StructType(ImmutableList.of(
                new StructField("lo", IntegerType.INSTANCE, true, "")));
        StructType requiredStruct = new StructType(ImmutableList.of(
                new StructField("lo", IntegerType.INSTANCE, false, "")));
        Slot deltaStruct = new SlotReference("s", nullableStruct, false);

        Expression coerced = helper.coerceToSinkColumnType(deltaStruct, requiredStruct);
        Assertions.assertSame(deltaStruct, coerced,
                "dry-run coercion must not emit illegal Cast(STRUCT<nullable>, STRUCT<not-null>)");

        StructType nullableVarchar32 = new StructType(ImmutableList.of(
                new StructField("mn", VarcharType.createVarcharType(32), true, "")));
        StructType requiredVarchar65533 = new StructType(ImmutableList.of(
                new StructField("mn", VarcharType.createVarcharType(65533), false, "")));
        Slot deltaVarcharStruct = new SlotReference("st", nullableVarchar32, false);

        Expression widened = helper.coerceToSinkColumnType(deltaVarcharStruct, requiredVarchar65533);
        Cast cast = Assertions.assertInstanceOf(Cast.class, widened);
        StructType castTarget = Assertions.assertInstanceOf(StructType.class, cast.getDataType());
        Assertions.assertTrue(castTarget.getField("mn").isNullable(),
                "widening cast target must keep nullable struct field");
        Assertions.assertEquals(VarcharType.createVarcharType(65533), castTarget.getField("mn").getDataType());

        // ARRAY<STRUCT>, MAP<INT, STRUCT>, and nested STRUCT<inner: STRUCT>.
        Slot deltaArray = new SlotReference("arr", ArrayType.of(nullableStruct), false);
        Assertions.assertSame(deltaArray, helper.coerceToSinkColumnType(deltaArray, ArrayType.of(requiredStruct)));

        Slot deltaMap = new SlotReference("mp", MapType.of(IntegerType.INSTANCE, nullableVarchar32), false);
        Cast mapCast = Assertions.assertInstanceOf(Cast.class,
                helper.coerceToSinkColumnType(deltaMap, MapType.of(IntegerType.INSTANCE, requiredVarchar65533)));
        MapType mapTarget = Assertions.assertInstanceOf(MapType.class, mapCast.getDataType());
        Assertions.assertTrue(((StructType) mapTarget.getValueType()).getField("mn").isNullable());

        StructType nestedIn = new StructType(ImmutableList.of(new StructField("inner", nullableStruct, false, "")));
        StructType nestedTgt = new StructType(ImmutableList.of(new StructField("inner", requiredStruct, false, "")));
        Slot deltaNested = new SlotReference("ns", nestedIn, false);
        Assertions.assertSame(deltaNested, helper.coerceToSinkColumnType(deltaNested, nestedTgt));
    }

    @Test
    void testFinalizeQueryUnwrapsAliasRelaxesBindSinkStructCastAndWidensOldMvFallback() {
        StructType nullableVarchar32 = new StructType(ImmutableList.of(
                new StructField("mn", VarcharType.createVarcharType(32), true, "")));
        StructType requiredVarchar65533 = new StructType(ImmutableList.of(
                new StructField("mn", VarcharType.createVarcharType(65533), false, "")));
        StructType nullableVarchar65533 = new StructType(ImmutableList.of(
                new StructField("mn", VarcharType.createVarcharType(65533), true, "")));

        Slot kSlot = new SlotReference("k", IntegerType.INSTANCE, false);
        Slot rootStructSlot = new SlotReference("st", nullableVarchar32, false);
        Slot oldMvStructSlot = new SlotReference("__doris_ivm_old_mv_st", requiredVarchar65533, true);
        Slot dmlFactor = new SlotReference(Column.IVM_DML_FACTOR_COL, IntegerType.INSTANCE, false);
        Slot sequence = new SlotReference(Column.SEQUENCE_COL, BigIntType.INSTANCE, false);

        LogicalEmptyRelation rootPlan = new LogicalEmptyRelation(new RelationId(201),
                ImmutableList.of(kSlot, rootStructSlot));
        LogicalEmptyRelation deltaPlan = new LogicalEmptyRelation(new RelationId(202),
                ImmutableList.of(kSlot, rootStructSlot, oldMvStructSlot, dmlFactor, sequence));

        // Simulate BindSink adapter project wrapping CTAS-widened STRUCT cast with NOT NULL field.
        LogicalProject<?> adapterProject = new LogicalProject<>(ImmutableList.of(
                new Alias(kSlot, "k"),
                new Alias(new Cast(rootStructSlot, requiredVarchar65533), "st"),
                new Alias(new BigIntLiteral(0L), Column.SEQUENCE_COL),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN)), rootPlan);

        MTMV mtmv = buildMtmvFromPlan(ImmutableList.of(
                kSlot, new SlotReference("st", requiredVarchar65533, false)));
        IvmIncrRefreshContext ctx = new IvmIncrRefreshContext(
                mtmv, new ConnectContext(), new IvmRewriteResult(), false);
        IvmDeltaRewriteResult rewriteResult = new IvmDeltaRewriteResult(
                deltaPlan, dmlFactor, sequence, 0,
                ImmutableSet.of(), ImmutableMap.of("st", oldMvStructSlot));

        Plan finalized = helper.finalizeQuery(
                Pair.of(rootPlan, ImmutableList.of(adapterProject)), rewriteResult, ctx, Collections.emptyMap());
        LogicalProject<?> attachedAdapter = Assertions.assertInstanceOf(LogicalProject.class, finalized);
        LogicalProject<?> deleteSignProject = Assertions.assertInstanceOf(LogicalProject.class, attachedAdapter.child());
        NamedExpression stExpr = deleteSignProject.getProjects().stream()
                .filter(e -> "st".equals(e.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("missing st projection"));
        Alias stAlias = Assertions.assertInstanceOf(Alias.class, stExpr);
        If ifExpr = Assertions.assertInstanceOf(If.class, stAlias.child());
        Assertions.assertInstanceOf(LessThan.class, ifExpr.child(0));
        Assertions.assertEquals(nullableVarchar65533, ifExpr.getDataType());
        Assertions.assertEquals(nullableVarchar65533, ifExpr.child(1).getDataType());
        Assertions.assertEquals(nullableVarchar65533, ifExpr.child(2).getDataType());
        Cast deleteCast = Assertions.assertInstanceOf(Cast.class, ifExpr.child(1));
        Assertions.assertEquals(oldMvStructSlot, deleteCast.child());
        Cast liveCast = Assertions.assertInstanceOf(Cast.class, ifExpr.child(2));
        Assertions.assertEquals(rootStructSlot, liveCast.child());

        // Same-type BindSink Cast whose only difference is required vs nullable struct field is eliminated.
        StructType nullableInt = new StructType(ImmutableList.of(
                new StructField("lo", IntegerType.INSTANCE, true, "")));
        StructType requiredInt = new StructType(ImmutableList.of(
                new StructField("lo", IntegerType.INSTANCE, false, "")));
        Slot rootIntStruct = new SlotReference("st", nullableInt, false);
        Slot oldMvIntStruct = new SlotReference("__doris_ivm_old_mv_st", requiredInt, true);
        LogicalEmptyRelation sameTypeRoot = new LogicalEmptyRelation(
                new RelationId(203), ImmutableList.of(kSlot, rootIntStruct));
        LogicalEmptyRelation sameTypeDelta = new LogicalEmptyRelation(
                new RelationId(204), ImmutableList.of(kSlot, rootIntStruct, oldMvIntStruct, dmlFactor, sequence));
        LogicalProject<?> sameTypeAdapter = new LogicalProject<>(ImmutableList.of(
                new Alias(kSlot, "k"),
                new Alias(new Cast(rootIntStruct, requiredInt), "st"),
                new Alias(new BigIntLiteral(0L), Column.SEQUENCE_COL),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN)), sameTypeRoot);
        MTMV sameTypeMtmv = buildMtmvFromPlan(ImmutableList.of(
                kSlot, new SlotReference("st", requiredInt, false)));
        IvmIncrRefreshContext sameTypeCtx = new IvmIncrRefreshContext(
                sameTypeMtmv, new ConnectContext(), new IvmRewriteResult(), false);
        Plan sameTypeFinalized = helper.finalizeQuery(
                Pair.of(sameTypeRoot, ImmutableList.of(sameTypeAdapter)),
                new IvmDeltaRewriteResult(sameTypeDelta, dmlFactor, sequence, 0,
                        ImmutableSet.of(), ImmutableMap.of("st", oldMvIntStruct)),
                sameTypeCtx, Collections.emptyMap());
        LogicalProject<?> sameTypeDeleteProj = Assertions.assertInstanceOf(
                LogicalProject.class, ((LogicalProject<?>) sameTypeFinalized).child());
        NamedExpression sameTypeSt = sameTypeDeleteProj.getProjects().stream()
                .filter(e -> "st".equals(e.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("missing st projection"));
        If sameTypeIf = Assertions.assertInstanceOf(If.class, ((Alias) sameTypeSt).child());
        Assertions.assertEquals(nullableInt, sameTypeIf.getDataType());
        Assertions.assertInstanceOf(Cast.class, sameTypeIf.child(1));
        Assertions.assertEquals(rootIntStruct, sameTypeIf.child(2),
                "redundant Cast(STRUCT<nullable>, STRUCT<not-null>) must be stripped");
    }

    @Test
    void testRemapScanOutputForPreSnapshotPreservesExprId() throws Exception {
        ConnectContext connectContext = newConnectContext();
        connectContext.setThreadLocalInfo();
        try {
            LogicalOlapScan scan = buildScanForTable(1, "t_pre");
            OlapTableStream stream = (OlapTableStream) Env.getCurrentInternalCatalog()
                    .getDbOrAnalysisException("test_db")
                    .getTableOrAnalysisException(IvmUtil.streamName(0L, scan.getTable().getFullQualifiers()));

            LogicalPlan preSnapshot = scan.withSnapshot(true, stream);
            LogicalPlan remapped = helper.remapOlapScanToPlan(scan, preSnapshot);

            Assertions.assertInstanceOf(LogicalProject.class, remapped);
            Assertions.assertInstanceOf(LogicalOlapTableStreamScan.class, remapped.child(0));
            LogicalOlapTableStreamScan snapshotChild = (LogicalOlapTableStreamScan) remapped.child(0);
            Assertions.assertTrue(snapshotChild.isSnapshot());
            Assertions.assertFalse(snapshotChild.isIncremental());
            Assertions.assertFalse(snapshotChild.isReset());
            for (int i = 0; i < scan.getOutput().size(); i++) {
                Assertions.assertEquals(scan.getOutput().get(i).getExprId(), remapped.getOutput().get(i).getExprId());
                Assertions.assertEquals(scan.getOutput().get(i).getName(), remapped.getOutput().get(i).getName());
            }
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testRemapScanOutputForPostSnapshotPreservesExprId() {
        LogicalOlapScan scan = buildScanForTable(2, "t_post");

        LogicalPlan postSnapshot = scan.withSnapshot(false, getRegisteredStream(scan.getTable(), 0L));
        LogicalPlan remapped = helper.remapOlapScanToPlan(scan, postSnapshot);

        Assertions.assertInstanceOf(LogicalProject.class, remapped);
        Assertions.assertInstanceOf(LogicalOlapScan.class, remapped.child(0));
        Assertions.assertFalse(remapped.child(0) instanceof LogicalOlapTableStreamScan);
        for (int i = 0; i < scan.getOutput().size(); i++) {
            Assertions.assertEquals(scan.getOutput().get(i).getExprId(), remapped.getOutput().get(i).getExprId());
            Assertions.assertEquals(scan.getOutput().get(i).getName(), remapped.getOutput().get(i).getName());
        }
    }

    @Test
    void testRemapScanOutputMissingVisibleColumnThrows() {
        LogicalOlapScan scan = buildScanForTable(3, "t_missing");
        LogicalPlan newPlan = new LogicalEmptyRelation(new RelationId(99), ImmutableList.of());

        Assertions.assertThrows(AnalysisException.class, () -> helper.remapOlapScanToPlan(scan, newPlan));
    }

    @Test
    void testRemapProjectChildToPreSnapshotPreservesExprId() {
        LogicalOlapTableStreamScan deltaScan = buildDeltaScanForTable(4, "t_proj_pre");
        NamedExpression aliasId = new Alias(deltaScan.getOutput().get(0), "alias_id");
        NamedExpression passthroughName = (NamedExpression) deltaScan.getOutput().get(1);
        LogicalProject<LogicalOlapTableStreamScan> oldProject = new LogicalProject<>(
                ImmutableList.of(aliasId, passthroughName), deltaScan);

        LogicalPlan newChild = deltaScan.withReadMode(StreamReadMode.SNAPSHOT);
        LogicalProject<?> remapped = helper.remapStreamScanToPlan(oldProject, newChild);

        Assertions.assertInstanceOf(LogicalOlapTableStreamScan.class, remapped.child());
        Assertions.assertEquals(oldProject.getOutput().get(0).getExprId(), remapped.getOutput().get(0).getExprId());
        Assertions.assertEquals(oldProject.getOutput().get(0).getName(), remapped.getOutput().get(0).getName());
        Assertions.assertEquals(oldProject.getOutput().get(1).getExprId(), remapped.getOutput().get(1).getExprId());
        Assertions.assertEquals(oldProject.getOutput().get(1).getName(), remapped.getOutput().get(1).getName());
    }

    @Test
    void testRemapProjectChildToPostSnapshotPreservesExprId() {
        LogicalOlapTableStreamScan deltaScan = buildDeltaScanForTable(5, "t_proj_post");
        NamedExpression aliasId = new Alias(deltaScan.getOutput().get(0), "alias_id");
        NamedExpression passthroughName = (NamedExpression) deltaScan.getOutput().get(1);
        LogicalProject<LogicalOlapTableStreamScan> oldProject = new LogicalProject<>(
                ImmutableList.of(aliasId, passthroughName), deltaScan);

        LogicalPlan newChild = buildPostSnapshotScan(deltaScan);
        LogicalProject<?> remapped = helper.remapStreamScanToPlan(oldProject, newChild);

        Assertions.assertInstanceOf(LogicalOlapScan.class, remapped.child());
        Assertions.assertFalse(remapped.child() instanceof LogicalOlapTableStreamScan);
        Assertions.assertEquals(oldProject.getOutput().get(0).getExprId(), remapped.getOutput().get(0).getExprId());
        Assertions.assertEquals(oldProject.getOutput().get(1).getExprId(), remapped.getOutput().get(1).getExprId());
    }

    @Test
    void testRemapProjectChildToPostSnapshotFillsHiddenSlotWithNull() {
        LogicalOlapTableStreamScan deltaScan = buildDeltaScanForTable(6, "t_proj_missing");
        NamedExpression missingStreamColumn = new SlotReference("__DORIS_FAKE_HIDDEN__", IntegerType.INSTANCE, true);
        LogicalProject<LogicalOlapTableStreamScan> oldProject = new LogicalProject<>(
                ImmutableList.of(missingStreamColumn), deltaScan);

        LogicalPlan newChild = buildPostSnapshotScan(deltaScan);
        LogicalProject<?> remapped = helper.remapStreamScanToPlan(oldProject, newChild);
        Assertions.assertInstanceOf(Alias.class, remapped.getProjects().get(0));
        Assertions.assertInstanceOf(NullLiteral.class,
                ((Alias) remapped.getProjects().get(0)).child());
    }

    @Test
    void testRemapProjectChildToPostSnapshotKeepsAliasNullLiteral() {
        LogicalOlapTableStreamScan deltaScan = buildDeltaScanForTable(7, "t_proj_alias_missing");
        NamedExpression hiddenAlias = new Alias(new NullLiteral(IntegerType.INSTANCE), "__DORIS_FAKE_HIDDEN__");
        LogicalProject<LogicalOlapTableStreamScan> oldProject = new LogicalProject<>(
                ImmutableList.of(hiddenAlias), deltaScan);

        LogicalPlan newChild = buildPostSnapshotScan(deltaScan);
        LogicalProject<?> remapped = helper.remapStreamScanToPlan(oldProject, newChild);
        Assertions.assertInstanceOf(Alias.class, remapped.getProjects().get(0));
        Assertions.assertInstanceOf(NullLiteral.class, ((Alias) remapped.getProjects().get(0)).child());
    }

    @Test
    void testRemapStreamScanToPlanRebindsDeleteSignAndVersionFallbacks() {
        ConnectContext connectContext = newConnectContext();
        connectContext.setThreadLocalInfo();
        try {
            LogicalOlapScan olapScan = buildScanWithHiddenColumns();
            OlapTable baseTable = olapScan.getTable();
            OlapTableStream stream = new OlapTableStream(10_008L, "hidden_column_stream", baseTable);
            LogicalOlapTableStreamScan streamScan = new LogicalOlapTableStreamScan(
                    new RelationId(100), new OlapTableStreamWrapper(stream, baseTable, ImmutableList.of()),
                    ImmutableList.of("test_db"),
                    ImmutableList.of(), ImmutableList.of(), Optional.empty(), ImmutableList.of());
            LogicalProject<?> streamProject = (LogicalProject<?>) helper.remapOlapScanToPlan(olapScan, streamScan);

            Assertions.assertEquals(new TinyIntLiteral((byte) 0),
                    findAliasChild(streamProject, Column.DELETE_SIGN));
            Assertions.assertEquals(new BigIntLiteral(0L),
                    findAliasChild(streamProject, Column.VERSION_COL));
            Assertions.assertEquals(new BigIntLiteral(0L),
                    findAliasChild(streamProject, Column.SEQUENCE_COL));

            LogicalPlan snapshotPlan = buildPostSnapshotScan(streamScan);
            LogicalProject<?> remapped = helper.remapStreamScanToPlan(streamProject, snapshotPlan);

            Assertions.assertEquals(helper.findSlotByName(snapshotPlan.getOutput(), Column.DELETE_SIGN),
                    findAliasChild(remapped, Column.DELETE_SIGN));
            Assertions.assertEquals(helper.findSlotByName(snapshotPlan.getOutput(), Column.VERSION_COL),
                    findAliasChild(remapped, Column.VERSION_COL));
            Assertions.assertEquals(helper.findSlotByName(snapshotPlan.getOutput(), Column.SEQUENCE_COL),
                    findAliasChild(remapped, Column.SEQUENCE_COL));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testStreamScanExposesUpstreamIvmHiddenKeyColumnsDuringIvmRewrite() {
        String hiddenKeyName = Column.IVM_KEY_COL_PREFIX + "1_id_COL__";
        Column rowIdCol = new Column(Column.IVM_ROW_ID_COL, ScalarType.createType(PrimitiveType.LARGEINT), true,
                AggregateType.NONE, false, "", false, Column.COLUMN_UNIQUE_ID_INIT_VALUE);
        Column hiddenKeyCol = new Column(hiddenKeyName, ScalarType.createType(PrimitiveType.INT), true,
                AggregateType.NONE, true, "", false, Column.COLUMN_UNIQUE_ID_INIT_VALUE);
        Column visibleK = new Column("k", Type.INT, false, AggregateType.NONE, "0", "");
        Column visibleV = new Column("v", Type.INT, false, AggregateType.NONE, "0", "");
        Column hiddenAggCount = new Column(Column.IVM_AGG_COUNT_COL, ScalarType.createType(PrimitiveType.BIGINT),
                false, AggregateType.NONE, false, "", false, Column.COLUMN_UNIQUE_ID_INIT_VALUE);
        List<Column> columns = ImmutableList.of(rowIdCol, hiddenKeyCol, visibleK, visibleV, hiddenAggCount);
        OlapTable upstreamMv = new OlapTable(9L, "ivm1_full_keys", columns, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(3, ImmutableList.of(rowIdCol)));
        upstreamMv.setIndexMeta(-1L, upstreamMv.getName(), upstreamMv.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        upstreamMv.setQualifiedDbName("test_db");
        OlapTableStream stream = new OlapTableStream(10_009L, "ivm1_full_keys_stream", upstreamMv);
        LogicalOlapScan originalScan = new LogicalOlapScan(new RelationId(109), upstreamMv, ImmutableList.of("test_db"));

        // Outside IVM rewrite, hidden key columns must remain hidden from user stream scans.
        ConnectContext.remove();
        LogicalOlapTableStreamScan userStreamScan = new LogicalOlapTableStreamScan(
                new RelationId(110), new OlapTableStreamWrapper(stream, upstreamMv, ImmutableList.of()),
                ImmutableList.of("test_db"), ImmutableList.of(), ImmutableList.of(),
                Optional.empty(), ImmutableList.of());
        Assertions.assertNull(helper.findSlotByNameOrNull(userStreamScan.getOutput(), Column.IVM_ROW_ID_COL));
        Assertions.assertNull(helper.findSlotByNameOrNull(userStreamScan.getOutput(), hiddenKeyName));
        Assertions.assertNull(helper.findSlotByNameOrNull(userStreamScan.getOutput(), Column.IVM_AGG_COUNT_COL));

        // During IVM rewrite, both INCREMENTAL and SNAPSHOT stream scans expose hidden key columns
        // so delta/snapshot remapping binds the real hidden key slots instead of falling back to NULL,
        // while non-key hidden IVM columns stay filtered out.
        ConnectContext connectContext = newConnectContext();
        connectContext.setThreadLocalInfo();
        try {
            LogicalOlapTableStreamScan incrStreamScan = new LogicalOlapTableStreamScan(
                    new RelationId(111), new OlapTableStreamWrapper(stream, upstreamMv, ImmutableList.of()),
                    ImmutableList.of("test_db"), ImmutableList.of(), ImmutableList.of(),
                    Optional.empty(), ImmutableList.of());
            Slot incrRowIdSlot = helper.findSlotByNameOrNull(incrStreamScan.getOutput(), Column.IVM_ROW_ID_COL);
            Slot incrHiddenKeySlot = helper.findSlotByNameOrNull(incrStreamScan.getOutput(), hiddenKeyName);
            Assertions.assertNotNull(incrRowIdSlot);
            Assertions.assertNotNull(incrHiddenKeySlot);
            Assertions.assertNull(helper.findSlotByNameOrNull(incrStreamScan.getOutput(), Column.IVM_AGG_COUNT_COL));

            List<NamedExpression> remappedDelta = helper.remapDeltaScanOutputs(originalScan, incrStreamScan);
            LogicalProject<?> deltaProject = new LogicalProject<>(remappedDelta, incrStreamScan);
            Assertions.assertEquals(incrRowIdSlot, findAliasChild(deltaProject, Column.IVM_ROW_ID_COL));
            Assertions.assertEquals(incrHiddenKeySlot, findAliasChild(deltaProject, hiddenKeyName));
            Assertions.assertInstanceOf(NullLiteral.class, findAliasChild(deltaProject, Column.IVM_AGG_COUNT_COL));

            LogicalOlapTableStreamScan snapshotStreamScan = incrStreamScan.withReadMode(StreamReadMode.SNAPSHOT);
            Slot snapshotHiddenKeySlot = helper.findSlotByNameOrNull(snapshotStreamScan.getOutput(), hiddenKeyName);
            Assertions.assertNotNull(snapshotHiddenKeySlot);
            LogicalProject<?> snapshotProject = (LogicalProject<?>) helper.remapOlapScanToPlan(
                    originalScan, snapshotStreamScan);
            Assertions.assertEquals(snapshotHiddenKeySlot, findAliasChild(snapshotProject, hiddenKeyName));
        } finally {
            ConnectContext.remove();
        }
    }

    private LogicalOlapScan buildScanWithHiddenColumns() {
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("name", Type.STRING, true, AggregateType.NONE, "", ""),
                new Column(Column.DELETE_SIGN, ScalarType.createType(PrimitiveType.TINYINT), false,
                        AggregateType.NONE, false, "", false, Column.COLUMN_UNIQUE_ID_INIT_VALUE),
                new Column(Column.SEQUENCE_COL, ScalarType.createType(PrimitiveType.BIGINT), false,
                        AggregateType.NONE, false, "", false, Column.COLUMN_UNIQUE_ID_INIT_VALUE),
                new Column(Column.VERSION_COL, ScalarType.createType(PrimitiveType.BIGINT), false,
                        AggregateType.NONE, false, "", false, Column.COLUMN_UNIQUE_ID_INIT_VALUE));
        OlapTable table = new OlapTable(8L, "t_proj_hidden_fallback", columns, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(3, ImmutableList.of(columns.get(0))));
        table.setIndexMeta(-1L, table.getName(), table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        table.setQualifiedDbName("test_db");
        return new LogicalOlapScan(new RelationId(99), table, ImmutableList.of("test_db"));
    }

    private Expression findAliasChild(LogicalProject<?> project, String name) {
        for (NamedExpression expression : project.getProjects()) {
            if (expression.getName().equals(name)) {
                return ((Alias) expression).child();
            }
        }
        throw new AssertionError("missing project for " + name);
    }

}
