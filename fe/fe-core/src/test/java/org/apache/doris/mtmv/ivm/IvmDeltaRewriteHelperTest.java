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
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.LinkedHashMap;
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

    @Test
    void testFinalizeQueryGuardsNotNullNonKeyColumnsOnDeleteRows() {
        MTMV mtmv = Mockito.mock(MTMV.class);
        Column keyCol = new Column("k", Type.INT, true, AggregateType.NONE, false, null, "");
        Column maxIntCol = new Column("mx", Type.INT, false, AggregateType.NONE, false, null, "");
        Column minStrCol = new Column("mn", ScalarType.createVarcharType(32), false, AggregateType.NONE, false,
                null, "");
        Column maxDtCol = new Column("md", ScalarType.createDatetimeV2Type(3), false, AggregateType.NONE, false,
                null, "");
        Column avgCol = new Column("av", Type.DOUBLE, false, AggregateType.NONE, false, null, "");
        Column nonNullSlotCol = new Column("cnt", Type.BIGINT, false, AggregateType.NONE, false, null, "");
        Column nullableCol = new Column("opt_mx", Type.INT, false, AggregateType.NONE, true, null, "");
        Column variantCol = new Column("var_col", Type.VARIANT, false, AggregateType.NONE, false, null, "");

        Mockito.when(mtmv.getInsertedColumnNames()).thenReturn(
                ImmutableList.of("k", "mx", "mn", "md", "av", "cnt", "opt_mx", "var_col"));
        Mockito.when(mtmv.getColumn("k")).thenReturn(keyCol);
        Mockito.when(mtmv.getColumn("mx")).thenReturn(maxIntCol);
        Mockito.when(mtmv.getColumn("mn")).thenReturn(minStrCol);
        Mockito.when(mtmv.getColumn("md")).thenReturn(maxDtCol);
        Mockito.when(mtmv.getColumn("av")).thenReturn(avgCol);
        Mockito.when(mtmv.getColumn("cnt")).thenReturn(nonNullSlotCol);
        Mockito.when(mtmv.getColumn("opt_mx")).thenReturn(nullableCol);
        Mockito.when(mtmv.getColumn("var_col")).thenReturn(variantCol);

        Slot keySlot = new SlotReference("k", IntegerType.INSTANCE, true);
        Slot maxIntSlot = new SlotReference("mx", IntegerType.INSTANCE, true);
        Slot minStrSlot = new SlotReference("mn", VarcharType.createVarcharType(32), true);
        Slot maxDtSlot = new SlotReference("md", DateTimeV2Type.of(3), true);
        Slot avgSlot = new SlotReference("av", DoubleType.INSTANCE, true);
        Slot nonNullSlot = new SlotReference("cnt", BigIntType.INSTANCE, false);
        Slot nullableSlot = new SlotReference("opt_mx", IntegerType.INSTANCE, true);
        Slot variantSlot = new SlotReference("var_col", VariantType.INSTANCE, true);
        Slot dmlFactorSlot = new SlotReference(Column.IVM_DML_FACTOR_COL, TinyIntType.INSTANCE, false);
        Slot sequenceSlot = new SlotReference(Column.SEQUENCE_COL, BigIntType.INSTANCE, false);

        LogicalEmptyRelation source = new LogicalEmptyRelation(new RelationId(201), ImmutableList.of(
                keySlot, maxIntSlot, minStrSlot, maxDtSlot, avgSlot, nonNullSlot, nullableSlot, variantSlot,
                dmlFactorSlot, sequenceSlot));
        IvmDeltaRewriteResult deltaResult = new IvmDeltaRewriteResult(source, dmlFactorSlot, sequenceSlot, 0);
        IvmIncrRefreshContext ctx = new IvmIncrRefreshContext(mtmv, newConnectContext(), null, false);

        LogicalProject<?> finalProject = (LogicalProject<?>) helper.finalizeQuery(
                Pair.of(source, ImmutableList.of()), deltaResult, ctx);

        // Key column, already non-null slot, nullable target column, and type without zeroValue stay unwrapped.
        Assertions.assertSame(keySlot, findProjectExpr(finalProject, "k"));
        Assertions.assertSame(nonNullSlot, findProjectExpr(finalProject, "cnt"));
        Assertions.assertSame(nullableSlot, findProjectExpr(finalProject, "opt_mx"));
        Assertions.assertSame(variantSlot, findProjectExpr(finalProject, "var_col"));

        // Non-empty prefixChain (attachAdapterProject) must rebind to the guarded Alias ExprId.
        LogicalProject<?> adapter = new LogicalProject<>(ImmutableList.of(
                new Alias(keySlot, "k"),
                new Alias(maxIntSlot, "mx"),
                new Alias(minStrSlot, "mn"),
                new Alias(maxDtSlot, "md"),
                new Alias(avgSlot, "av"),
                new Alias(nonNullSlot, "cnt"),
                new Alias(nullableSlot, "opt_mx"),
                new Alias(variantSlot, "var_col"),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN),
                new Alias(new BigIntLiteral(0L), Column.SEQUENCE_COL)), source);
        LogicalProject<?> adapted = (LogicalProject<?>) helper.finalizeQuery(
                Pair.of(source, ImmutableList.of(adapter)), deltaResult, ctx);
        Slot guardedMxOutput = helper.findSlotByName(adapted.child().getOutput(), "mx");
        Assertions.assertEquals(guardedMxOutput.getExprId(),
                ((Slot) findAliasChild(adapted, "mx")).getExprId());

        // Non-key NOT NULL target columns with nullable upstream slots must be guarded only when
        // both dml_factor < 0 and slot IS NULL, preserving original slots on live rows.
        Map<String, Slot> guardedSlots = new LinkedHashMap<>();
        guardedSlots.put("mx", maxIntSlot);
        guardedSlots.put("mn", minStrSlot);
        guardedSlots.put("md", maxDtSlot);
        guardedSlots.put("av", avgSlot);
        for (Map.Entry<String, Slot> entry : guardedSlots.entrySet()) {
            String col = entry.getKey();
            Slot origSlot = entry.getValue();
            Expression expr = findAliasChild(finalProject, col);
            Assertions.assertInstanceOf(If.class, expr, "expected If guard for " + col);
            If ifExpr = (If) expr;
            Assertions.assertInstanceOf(And.class, ifExpr.child(0));
            And cond = (And) ifExpr.child(0);
            Assertions.assertInstanceOf(LessThan.class, cond.child(0));
            LessThan lt = (LessThan) cond.child(0);
            Assertions.assertSame(dmlFactorSlot, lt.child(0));
            Assertions.assertEquals(new TinyIntLiteral((byte) 0), lt.child(1));
            Assertions.assertInstanceOf(IsNull.class, cond.child(1));
            Assertions.assertSame(origSlot, cond.child(1).child(0));
            Assertions.assertFalse(ifExpr.child(1).nullable(), "placeholder must be non-null for " + col);
            Assertions.assertEquals(origSlot.getDataType(), ifExpr.child(1).getDataType());
            Assertions.assertSame(origSlot, ifExpr.child(2),
                    "non-delete and non-null branch must forward original slot for " + col);
        }
    }

    private NamedExpression findProjectExpr(LogicalProject<?> project, String name) {
        for (NamedExpression expression : project.getProjects()) {
            if (expression.getName().equals(name)) {
                return expression;
            }
        }
        throw new AssertionError("missing project for " + name);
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
