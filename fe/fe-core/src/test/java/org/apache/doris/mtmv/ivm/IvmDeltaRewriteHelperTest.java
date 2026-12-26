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
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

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
    void testFindSlotByName_caseInsensitiveFallbackAndExactPreference() {
        Slot lowerId = new SlotReference("id", IntegerType.INSTANCE, true);
        Assertions.assertSame(lowerId, helper.findSlotByName(ImmutableList.of(lowerId), "ID"));

        Slot upperId = new SlotReference("ID", IntegerType.INSTANCE, true);
        List<Slot> both = ImmutableList.of(lowerId, upperId);
        Assertions.assertSame(lowerId, helper.findSlotByName(both, "id"));
        Assertions.assertSame(upperId, helper.findSlotByName(both, "ID"));
        Assertions.assertNull(helper.findSlotByNameOrNull(both, "Id"));
        Assertions.assertThrows(IvmException.class, () -> helper.findSlotByName(both, "Id"));

        // Indexed and linear lookups share the same ambiguity contract for duplicate-named slots
        Slot upperId2 = new SlotReference("ID", IntegerType.INSTANCE, true);
        List<Slot> dupUpper = ImmutableList.of(upperId, upperId2);
        IvmDeltaRewriteHelper.SlotNameIndex dupIndex = helper.indexOutputsByName(dupUpper);
        Assertions.assertSame(upperId, helper.findSlotByNameOrNull(dupUpper, "ID"));
        Assertions.assertSame(upperId, dupIndex.get("ID"));
        Assertions.assertNull(helper.findSlotByNameOrNull(dupUpper, "id"));
        Assertions.assertNull(dupIndex.get("id"));
    }

    @Test
    void testAlignDryRunOutputNames() {
        Slot upperId = new SlotReference("ID", IntegerType.INSTANCE, true);
        Slot valSlot = new SlotReference("val", IntegerType.INSTANCE, true);
        LogicalEmptyRelation deltaPlan = new LogicalEmptyRelation(new RelationId(204),
                ImmutableList.of(upperId, valSlot));

        Plan aligned = helper.alignDryRunOutputNames(deltaPlan, ImmutableList.of("id", "val"));
        Assertions.assertInstanceOf(LogicalProject.class, aligned);
        Assertions.assertEquals(ImmutableList.of("id", "val"),
                aligned.getOutput().stream().map(Slot::getName).collect(Collectors.toList()));

        Plan unchanged = helper.alignDryRunOutputNames(deltaPlan, ImmutableList.of("ID", "val"));
        Assertions.assertSame(deltaPlan, unchanged);
    }

    @Test
    void testFindSlotByName_unicodeSharpSDoesNotCollideWithSs() {
        Slot capitalSharpS = new SlotReference("ẞ", IntegerType.INSTANCE, true);
        Slot doubleS = new SlotReference("ss", IntegerType.INSTANCE, true);
        List<Slot> slots = ImmutableList.of(capitalSharpS, doubleS);

        // Catalog equivalence (String.CASE_INSENSITIVE_ORDER / equalsIgnoreCase) maps ß to ẞ, not ss.
        IvmDeltaRewriteHelper.SlotNameIndex index = helper.indexOutputsByName(slots);
        Assertions.assertSame(capitalSharpS, helper.findSlotByName(slots, "ß"));
        Assertions.assertSame(capitalSharpS, index.get("ß"));
        Assertions.assertSame(doubleS, helper.findSlotByName(slots, "ss"));
        Assertions.assertSame(doubleS, index.get("ss"));

        Slot rowIdSlot = new SlotReference(Column.IVM_ROW_ID_COL, IntegerType.INSTANCE, true);
        Slot dmlFactorSlot = new SlotReference(Column.IVM_DML_FACTOR_COL, TinyIntType.INSTANCE, false);
        Slot seqSlot = new SlotReference(Column.SEQUENCE_COL, BigIntType.INSTANCE, false);
        LogicalEmptyRelation deltaPlan = new LogicalEmptyRelation(new RelationId(205),
                ImmutableList.of(capitalSharpS, doubleS, rowIdSlot, dmlFactorSlot, seqSlot));
        IvmDeltaRewriteResult result = new IvmDeltaRewriteResult(deltaPlan, dmlFactorSlot, seqSlot, 1);

        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getInsertedColumnNames())
                .thenReturn(ImmutableList.of("ß", "ss", Column.IVM_ROW_ID_COL));
        IvmIncrRefreshContext ctx = new IvmIncrRefreshContext(mtmv, newConnectContext(), null, false);

        LogicalProject<?> finalized = (LogicalProject<?>) helper.finalizeQuery(
                Pair.of(deltaPlan, ImmutableList.of()), result, ctx);
        Alias sharpSAlias = (Alias) finalized.getProjects().get(0);
        Assertions.assertEquals("ß", sharpSAlias.getName());
        Assertions.assertEquals(capitalSharpS.getExprId(), ((Slot) sharpSAlias.child()).getExprId());
        Assertions.assertEquals(doubleS.getExprId(), finalized.getProjects().get(1).getExprId());
    }

    @Test
    void testRebindSinkOutputsCaseInsensitive() {
        Slot childId = new SlotReference("id", IntegerType.INSTANCE, true);
        Slot childGrp = new SlotReference("grpkey", IntegerType.INSTANCE, true);
        Slot sinkId = new SlotReference("ID", IntegerType.INSTANCE, true);
        Slot sinkGrp = new SlotReference("GrpKey", IntegerType.INSTANCE, true);

        List<NamedExpression> rebound = helper.rebindSinkOutputs(
                ImmutableList.of(sinkId, sinkGrp), ImmutableList.of(childId, childGrp), "sink");
        Assertions.assertEquals(ImmutableList.of(childId, childGrp), rebound);
    }

    @Test
    void testFinalizeQueryWithCaseMismatchedInsertedColumnsAndAdapterProject() {
        Slot idSlot = new SlotReference("id", IntegerType.INSTANCE, true);
        Slot grpSlot = new SlotReference("grpkey", IntegerType.INSTANCE, true);
        Slot rowIdSlot = new SlotReference(Column.IVM_ROW_ID_COL, IntegerType.INSTANCE, true);
        Slot dmlFactorSlot = new SlotReference(Column.IVM_DML_FACTOR_COL, TinyIntType.INSTANCE, false);
        Slot seqSlot = new SlotReference(Column.SEQUENCE_COL, BigIntType.INSTANCE, false);
        LogicalEmptyRelation deltaPlan = new LogicalEmptyRelation(new RelationId(201),
                ImmutableList.of(idSlot, grpSlot, rowIdSlot, dmlFactorSlot, seqSlot));
        IvmDeltaRewriteResult result = new IvmDeltaRewriteResult(deltaPlan, dmlFactorSlot, seqSlot, 1);

        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getInsertedColumnNames())
                .thenReturn(ImmutableList.of("ID", "GrpKey", Column.IVM_ROW_ID_COL));
        IvmIncrRefreshContext ctx = new IvmIncrRefreshContext(mtmv, newConnectContext(), null, false);

        Alias idAdapter = new Alias(idSlot, "ID");
        Alias grpAdapter = new Alias(grpSlot, "GrpKey");
        Alias rowIdAdapter = new Alias(rowIdSlot, Column.IVM_ROW_ID_COL);
        Alias seqAdapter = new Alias(new BigIntLiteral(0L), Column.SEQUENCE_COL);
        Alias delAdapter = new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN);
        LogicalProject<?> adapterProject = new LogicalProject<>(
                ImmutableList.of(idAdapter, grpAdapter, rowIdAdapter, seqAdapter, delAdapter), deltaPlan);

        Plan finalized = helper.finalizeQuery(
                Pair.of(deltaPlan, ImmutableList.of(adapterProject)), result, ctx);
        Assertions.assertInstanceOf(LogicalProject.class, finalized);
        LogicalProject<?> topAdapter = (LogicalProject<?>) finalized;
        Assertions.assertEquals(ImmutableList.of("ID", "GrpKey", Column.IVM_ROW_ID_COL,
                Column.SEQUENCE_COL, Column.DELETE_SIGN),
                topAdapter.getOutput().stream().map(Slot::getName).collect(Collectors.toList()));
        LogicalProject<?> deleteSignProject = (LogicalProject<?>) topAdapter.child();
        Assertions.assertEquals("ID", deleteSignProject.getOutput().get(0).getName());
        Assertions.assertEquals("GrpKey", deleteSignProject.getOutput().get(1).getName());
    }

    @Test
    void testMapJoinConjunctInputsPrefersExactNameWhenSidesDifferOnlyByCase() {
        Slot leftId = new SlotReference("id", IntegerType.INSTANCE, true);
        Slot rightId = new SlotReference("ID", IntegerType.INSTANCE, true);
        LogicalEmptyRelation left = new LogicalEmptyRelation(new RelationId(202), ImmutableList.of(leftId));
        LogicalEmptyRelation right = new LogicalEmptyRelation(new RelationId(203), ImmutableList.of(rightId));
        Slot conjunctLeft = new SlotReference("id", IntegerType.INSTANCE, true);
        Slot conjunctRight = new SlotReference("ID", IntegerType.INSTANCE, true);
        LogicalJoin<LogicalEmptyRelation, LogicalEmptyRelation> join = new LogicalJoin<>(
                JoinType.INNER_JOIN, ImmutableList.of(new EqualTo(conjunctLeft, conjunctRight)),
                left, right, JoinReorderContext.EMPTY);

        Map<Slot, Slot> slotMapping = new HashMap<>();
        helper.mapJoinConjunctInputs(join, left, right, slotMapping);
        Assertions.assertSame(leftId, slotMapping.get(conjunctLeft));
        Assertions.assertSame(rightId, slotMapping.get(conjunctRight));
    }

    @Test
    void testRootNonDetGuardKeepsSequenceSlot() {
        Slot dmlFactor = new SlotReference(Column.IVM_DML_FACTOR_COL, IntegerType.INSTANCE, false);
        Slot sequence = new SlotReference(Column.SEQUENCE_COL, IntegerType.INSTANCE, false);
        LogicalEmptyRelation source = new LogicalEmptyRelation(new RelationId(100),
                ImmutableList.of(dmlFactor, sequence));
        IvmDeltaRewriteResult guarded = helper.wrapDmlFactorWithRootNonDetGuard(
                new IvmDeltaRewriteResult(source, dmlFactor, sequence, 3));

        Assertions.assertNotEquals(dmlFactor, guarded.dmlFactorSlot);
        Assertions.assertEquals(sequence, guarded.sequenceSlot);
        Assertions.assertEquals(3, guarded.maxDeltaIndex);
        Assertions.assertTrue(guarded.plan.toString().contains(
                IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX));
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
