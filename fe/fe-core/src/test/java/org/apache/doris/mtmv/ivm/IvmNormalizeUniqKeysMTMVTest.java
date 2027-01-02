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
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.StreamReadMode;
import org.apache.doris.common.Pair;
import org.apache.doris.mtmv.ivm.agg.IvmAggFunctionKind;
import org.apache.doris.mtmv.ivm.agg.IvmAggMeta;
import org.apache.doris.mtmv.ivm.agg.IvmAggStateKey;
import org.apache.doris.mtmv.ivm.agg.IvmAggTarget;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.IvmNormalizeMTMV;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.BitmapUnion;
import org.apache.doris.nereids.trees.expressions.functions.agg.BitmapUnionCount;
import org.apache.doris.nereids.trees.expressions.functions.agg.CollectList;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.BitmapFromString;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cardinality;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MurmurHash3128;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UuidNumeric;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Repeat.RepeatType;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.Mockito;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

class IvmNormalizeUniqKeysMTMVTest {

    // DUP_KEYS table with changelog — row-id = __DORIS_ROW_LSN_COL__, deterministic
    private final LogicalOlapScan scan = PlanConstructor.newLogicalOlapScan(0, "t1", 0);

    @BeforeEach
    void setUp() {
        enableChangelog(scan.getTable());
    }

    @Test
    void testGateDisabledKeepsPlanUnchanged() {
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(scan, newJobContext(false));
        Assertions.assertSame(scan, result);
    }

    @Test
    void testCreateResultSinkNormalizesWithNoSignature() {
        Plan sink = new LogicalResultSink<>(ImmutableList.of(scan.getOutput().get(0)), scan);
        JobContext jobContext = newJobContextForRoot(sink, false, Collections.emptySet(),
                Optional.of(IvmRewriteContext.create("test_mtmv")));

        Plan result = new IvmNormalizeUniqKeysMTMV().normalizeRoot(sink, jobContext);

        Assertions.assertInstanceOf(LogicalResultSink.class, result);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        Assertions.assertNull(rewriteResult.getPlanSignature());
    }

    @Test
    void testIncrementalSignatureMismatchThrowsAtNormalize() {
        MTMV mtmv = mockIvmMtmv("stored-signature");
        Plan sink = signatureTestSink(mtmv);
        JobContext jobContext = newJobContextForRoot(sink, true, Collections.emptySet(),
                Optional.of(IvmRewriteContext.incremental(mtmv)));

        IvmException exception = Assertions.assertThrows(IvmException.class,
                () -> new IvmNormalizeUniqKeysMTMV().normalizeRoot(sink, jobContext));

        Assertions.assertEquals(IvmFailureReason.PLAN_SIGNATURE_MISMATCH, exception.getFailureReason());
        Assertions.assertTrue(exception.getMessage().contains("storedSignature=stored-signature"));
        Assertions.assertTrue(exception.getMessage().contains("currentSignature="));
    }

    @Test
    void testIncrementalWithoutSignaturePassesNormalize() {
        MTMV mtmv = mockIvmMtmv(null);
        Plan sink = signatureTestSink(mtmv);
        JobContext jobContext = newJobContextForRoot(sink, true, Collections.emptySet(),
                Optional.of(IvmRewriteContext.incremental(mtmv)));

        Plan result = new IvmNormalizeUniqKeysMTMV().normalizeRoot(sink, jobContext);

        Assertions.assertInstanceOf(LogicalOlapTableSink.class, result);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        Assertions.assertNotNull(rewriteResult.getPlanSignature());
        Assertions.assertNull(mtmv.getIvmInfo().getPlanSignature());
    }

    @Test
    void testPartitionRefreshRejectsSignatureDriftButCompleteCanRebuild() {
        MTMV mtmv = mockIvmMtmv("stored-signature");
        Plan sink = signatureTestSink(mtmv);
        JobContext partitions = newJobContextForRoot(sink, true, Collections.emptySet(),
                Optional.of(IvmRewriteContext.partitions(mtmv, Collections.emptyMap(), StreamReadMode.SNAPSHOT)));

        assertIvmException(IvmFailureReason.PLAN_SIGNATURE_MISMATCH,
                () -> new IvmNormalizeUniqKeysMTMV().normalizeRoot(sink, partitions));
        Assertions.assertNull(partitions.getCascadesContext().getIvmRewriteResult().orElseThrow()
                .getPlanSignature());

        JobContext complete = newJobContextForRoot(sink, true, Collections.emptySet(),
                Optional.of(IvmRewriteContext.complete(mtmv)));
        new IvmNormalizeUniqKeysMTMV().normalizeRoot(sink, complete);
        Assertions.assertNotNull(complete.getCascadesContext().getIvmRewriteResult().orElseThrow()
                .getPlanSignature());
    }

    @Test
    void testMowNormalizeRejectsRootWithoutSink() {
        JobContext jobContext = newJobContextForRoot(scan, true, Collections.emptySet(),
                Optional.of(IvmRewriteContext.incremental(mockIvmMtmv(null))));

        IvmException exception = Assertions.assertThrows(IvmException.class,
                () -> new IvmNormalizeUniqKeysMTMV().normalizeRoot(scan, jobContext));
        Assertions.assertEquals(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED, exception.getFailureReason());
        Assertions.assertTrue(exception.getMessage().contains("requires a table or result sink"));
    }

    private Plan signatureTestSink(MTMV mtmv) {
        LogicalOlapTableSink<Plan> sink = new LogicalOlapTableSink<>(new Database(), mtmv, ImmutableList.of(),
                ImmutableList.of(), ImmutableList.copyOf(scan.getOutput()), false, TPartialUpdateNewRowPolicy.APPEND,
                DMLCommandType.INSERT, scan);
        ImmutableList<Slot> targetSlots = ImmutableList.<Slot>builder()
                .add(new SlotReference(Column.IVM_ROW_ID_COL, IntegerType.INSTANCE, false))
                .addAll(scan.getOutput())
                .build();
        return sink.withChildAndUpdateOutput(scan, ImmutableList.of(), Collections.emptyMap(), targetSlots);
    }

    private static MTMV mockIvmMtmv(String signature) {
        MTMV mtmv = Mockito.mock(MTMV.class);
        IvmInfo ivmInfo = new IvmInfo();
        ivmInfo.setPlanSignature(signature);
        Column rowIdCol = new Column(Column.IVM_ROW_ID_COL, org.apache.doris.catalog.Type.INT, true, null, false,
                null, "row_id");
        Mockito.when(mtmv.getName()).thenReturn("mv_signature_test");
        Mockito.when(mtmv.getIvmInfo()).thenReturn(ivmInfo);
        Mockito.when(mtmv.getBaseSchema(true)).thenReturn(ImmutableList.of(rowIdCol));
        return mtmv;
    }

    @Test
    void testScanInjectsRowIdAtIndexZero() {
        JobContext jobContext = newJobContext(true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(scan, jobContext);

        // scan is wrapped in a project
        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> project = (LogicalProject<?>) result;
        Assertions.assertSame(scan, project.child());

        // first output is the row-id alias
        List<? extends Slot> outputs = project.getOutput();
        Assertions.assertEquals(scan.getOutput().size() + 1, outputs.size());
        Slot rowIdSlot = outputs.get(0);
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rowIdSlot.getName());

        // row-id expression is the row lsn slot for DUP_KEYS
        Alias rowIdAlias = (Alias) project.getProjects().get(0);
        Assertions.assertInstanceOf(SlotReference.class, rowIdAlias.child());
        Assertions.assertEquals(Column.ROW_LSN_COL, ((SlotReference) rowIdAlias.child()).getName());

        // the raw row lsn slot survives as the DUP identity key (same as a UNIQUE table's key)
        Assertions.assertTrue(project.getOutput().stream()
                .anyMatch(slot -> Column.ROW_LSN_COL.equals(slot.getName())));

        // IvmRewriteResult records deterministic for DUP_KEYS
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertEquals(1, rewriteResult.getRowIdDeterminism().size());
        Assertions.assertTrue(rewriteResult.getRowIdDeterminism().values().iterator().next());
    }

    @Test
    void testOneRowRelationInjectsStableRowId() {
        LogicalOneRowRelation oneRowRelation = new LogicalOneRowRelation(PlanConstructor.getNextRelationId(),
                ImmutableList.of(new Alias(new LargeIntLiteral(BigInteger.TEN), "c1")));
        JobContext jobContext = newJobContext(true);

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(oneRowRelation, jobContext);

        Assertions.assertInstanceOf(LogicalOneRowRelation.class, result);
        LogicalOneRowRelation normalized = (LogicalOneRowRelation) result;
        Assertions.assertEquals(2, normalized.getOutput().size());
        Slot rowId = normalized.getOutput().get(0);
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rowId.getName());
        Assertions.assertEquals(LargeIntType.INSTANCE, rowId.getDataType());
        Assertions.assertFalse(rowId.nullable());
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        Assertions.assertTrue(rewriteResult.isDeterministic(rowId));
    }

    @Test
    void testProjectOnScanPropagatesRowId() {
        Slot slot = scan.getOutput().get(0);
        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(slot), scan);

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(project, newJobContext(true));

        // outer project has row-id at index 0
        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> outer = (LogicalProject<?>) result;
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, outer.getOutput().get(0).getName());
        // child is the scan-wrapping project
        Assertions.assertInstanceOf(LogicalProject.class, outer.child());
        Assertions.assertSame(scan, ((LogicalProject<?>) outer.child()).child());
    }

    @Test
    void testProjectReplacesRowIdPlaceholderAndKeepsExprId() {
        Alias placeholder = new Alias(new NullLiteral(BigIntType.INSTANCE), Column.IVM_ROW_ID_COL);
        ExprId placeholderExprId = placeholder.getExprId();
        Slot slot = scan.getOutput().get(0);
        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(placeholder, slot), scan);

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(project, newJobContext(true));

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> rewrittenProject = (LogicalProject<?>) result;
        Assertions.assertInstanceOf(Alias.class, rewrittenProject.getProjects().get(0));
        Alias rewrittenRowId = (Alias) rewrittenProject.getProjects().get(0);
        Assertions.assertEquals(placeholderExprId, rewrittenRowId.getExprId());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rewrittenRowId.getName());
        Assertions.assertInstanceOf(Slot.class, rewrittenRowId.child());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, ((Slot) rewrittenRowId.child()).getName());
    }

    @Test
    void testSinkWithPlaceholderChildReplacesRowIdAndPreservesExprId() {
        // Simulate what BindSink produces for an incremental MTMV full-refresh:
        // a project child with user columns + a NULL placeholder for the IVM row-id at the end.
        Slot k1Slot = scan.getOutput().get(0);
        Alias rowIdPlaceholder = new Alias(new NullLiteral(BigIntType.INSTANCE), Column.IVM_ROW_ID_COL);
        ExprId placeholderExprId = rowIdPlaceholder.getExprId();
        LogicalProject<Plan> projectWithPlaceholder = new LogicalProject<>(
                ImmutableList.of(k1Slot, rowIdPlaceholder), scan);
        LogicalOlapTableSink<Plan> sink = new LogicalOlapTableSink<>(
                new Database(),
                scan.getTable(),
                ImmutableList.of(scan.getTable().getBaseSchema().get(0)),
                new ArrayList<>(),
                ImmutableList.of(k1Slot, rowIdPlaceholder.toSlot()),
                false,
                TPartialUpdateNewRowPolicy.APPEND,
                DMLCommandType.NONE,
                projectWithPlaceholder);

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(sink, newJobContextForRoot(sink, true));

        Assertions.assertInstanceOf(LogicalOlapTableSink.class, result);
        LogicalOlapTableSink<?> rewrittenSink = (LogicalOlapTableSink<?>) result;
        // child is a project with the placeholder replaced
        Assertions.assertInstanceOf(LogicalProject.class, rewrittenSink.child());
        LogicalProject<?> rewrittenProject = (LogicalProject<?>) rewrittenSink.child();
        // non-IVM column unchanged at index 0
        Assertions.assertEquals(k1Slot.getName(), rewrittenProject.getProjects().get(0).getName());
        // IVM placeholder at index 1 is now an Alias wrapping the real row-id scan slot
        Assertions.assertInstanceOf(Alias.class, rewrittenProject.getProjects().get(1));
        Alias rewrittenRowId = (Alias) rewrittenProject.getProjects().get(1);
        Assertions.assertEquals(placeholderExprId, rewrittenRowId.getExprId());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rewrittenRowId.getName());
        Assertions.assertInstanceOf(Slot.class, rewrittenRowId.child());
        // sink outputExprs updated via withChildAndUpdateOutput — row-id slot at index 1
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rewrittenSink.getOutputExprs().get(1).getName());
    }

    @Test
    void testLogicalOlapTableSinkKeepsSinkShapeAndNormalizesChild() {
        Slot slot = scan.getOutput().get(0);
        LogicalOlapTableSink<Plan> sink = new LogicalOlapTableSink<>(
                new Database(),
                scan.getTable(),
                ImmutableList.of(scan.getTable().getBaseSchema().get(0)),
                new ArrayList<>(),
                ImmutableList.of(slot),
                false,
                TPartialUpdateNewRowPolicy.APPEND,
                DMLCommandType.NONE,
                scan);

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(sink, newJobContextForRoot(sink, true));

        Assertions.assertInstanceOf(LogicalOlapTableSink.class, result);
        LogicalOlapTableSink<?> rewrittenSink = (LogicalOlapTableSink<?>) result;
        Assertions.assertEquals(ImmutableList.of(slot.getName()),
                rewrittenSink.getCols().stream().map(org.apache.doris.catalog.Column::getName)
                        .collect(Collectors.toList()));
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rewrittenSink.getOutputExprs().get(0).getName());
        Assertions.assertInstanceOf(LogicalProject.class, rewrittenSink.child());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rewrittenSink.child().getOutput().get(0).getName());
    }

    @Test
    void testMowTableRowIdIsDeterministic() {
        OlapTable mowTable = PlanConstructor.newOlapTable(10, "mow", 0, KeysType.UNIQUE_KEYS);
        TableProperty tableProperty = new TableProperty(new java.util.HashMap<>());
        tableProperty.setEnableUniqueKeyMergeOnWrite(true);
        mowTable.setTableProperty(tableProperty);
        enableChangelog(mowTable);
        LogicalOlapScan mowScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mowTable, ImmutableList.of("db"));

        JobContext jobContext = newJobContextForScan(mowScan, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(mowScan, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, result.getOutput().get(0).getName());
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertTrue(rewriteResult.getRowIdDeterminism().values().iterator().next());
    }

    @Test
    void testMorTableThrows() {
        // UNIQUE_KEYS without MOW (MOR) is not supported
        OlapTable morTable = PlanConstructor.newOlapTable(11, "mor", 0, KeysType.UNIQUE_KEYS);
        enableChangelog(morTable);
        LogicalOlapScan morScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), morTable, ImmutableList.of("db"));

        assertIvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(morScan, newJobContextForScan(morScan, true)));
    }

    @Test
    void testAggKeyTableThrows() {
        OlapTable aggTable = PlanConstructor.newOlapTable(12, "agg", 0, KeysType.AGG_KEYS);
        enableChangelog(aggTable);
        LogicalOlapScan aggScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), aggTable, ImmutableList.of("db"));

        assertIvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(aggScan, newJobContextForScan(aggScan, true)));
    }

    @Test
    void testExcludedAggKeyTableUsesDeterministicRowIdHashOnAggKeys() {
        OlapTable aggTable = newAggKeyOlapTableWithBoundDb(12, "agg", "test");
        LogicalOlapScan aggScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), aggTable, ImmutableList.of("test"));

        JobContext jobContext = newJobContextForRoot(aggScan, true,
                Collections.singleton(new TableNameInfo("internal", "test", "agg")));
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(aggScan, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> project = (LogicalProject<?>) result;
        Assertions.assertInstanceOf(Alias.class, project.getProjects().get(0));
        Alias rowIdAlias = (Alias) project.getProjects().get(0);
        // The single INT key is an eligible key type, so the row-id is the key itself
        Assertions.assertSame(aggScan.getOutput().get(0), rowIdAlias.child());
        Assertions.assertEquals(
                IvmUtil.buildRowIdHash(ImmutableList.of(aggScan.getOutput().get(0))).toSql(),
                rowIdAlias.child().toSql());
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertTrue(rewriteResult.getRowIdDeterminism().values().iterator().next());
    }

    @Test
    void testExcludedAggKeyRowIdDoesNotIncludeValueColumns() {
        OlapTable aggTable = newAggKeyOlapTableWithBoundDb(14, "agg_value_check", "test");
        LogicalOlapScan aggScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), aggTable, ImmutableList.of("test"));

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(aggScan, newJobContextForRoot(aggScan, true,
                Collections.singleton(new TableNameInfo("internal", "test", "agg_value_check"))));

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> project = (LogicalProject<?>) result;
        Assertions.assertInstanceOf(Alias.class, project.getProjects().get(0));
        Alias rowIdAlias = (Alias) project.getProjects().get(0);
        Assertions.assertNotEquals(
                IvmUtil.buildRowIdHash(aggScan.getOutput()).toSql(),
                rowIdAlias.child().toSql());
    }

    @Test
    void testExcludedMowTableUsesDeterministicRowId() {
        OlapTable mowTable = newOlapTableWithBoundDb(13, "excluded_mow", KeysType.UNIQUE_KEYS, "test");
        TableProperty tableProperty = new TableProperty(new java.util.HashMap<>());
        tableProperty.setEnableUniqueKeyMergeOnWrite(true);
        mowTable.setTableProperty(tableProperty);
        LogicalOlapScan mowScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mowTable, ImmutableList.of("test"));

        JobContext jobContext = newJobContextForRoot(mowScan, true,
                Collections.singleton(new TableNameInfo("internal", "test", "excluded_mow")));
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(mowScan, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> project = (LogicalProject<?>) result;
        Alias rowIdAlias = (Alias) project.getProjects().get(0);
        // Excluded MOW table should still compute deterministic row-id from unique key hash
        Assertions.assertInstanceOf(MurmurHash3128.class, rowIdAlias.child());
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertTrue(rewriteResult.getRowIdDeterminism().values().iterator().next());
    }

    @Test
    void testExcludedDupWithoutChangelogUsesUuidRowId() {
        // An excluded DUP trigger table without changelog has no __DORIS_ROW_LSN_COL__
        // column, so it keeps the legacy non-deterministic uuid row-id.
        OlapTable dupTable = newDupTableWithoutChangelogWithBoundDb(19, "excluded_dup", "test");
        LogicalOlapScan dupScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), dupTable, ImmutableList.of("test"));

        JobContext jobContext = newJobContextForRoot(dupScan, true,
                Collections.singleton(new TableNameInfo("internal", "test", "excluded_dup")));
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(dupScan, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> project = (LogicalProject<?>) result;
        Alias rowIdAlias = (Alias) project.getProjects().get(0);
        Assertions.assertInstanceOf(UuidNumeric.class, rowIdAlias.child());
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertFalse(rewriteResult.getRowIdDeterminism().values().iterator().next());
    }

    @Test
    void testBaseTableWithoutChangelogThrowsIvmException() {
        OlapTable noChangelogTable = PlanConstructor.newOlapTable(15, "no_changelog", 0, KeysType.DUP_KEYS);
        LogicalOlapScan noChangelogScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), noChangelogTable, ImmutableList.of("db"));

        IvmException exception = Assertions.assertThrows(IvmException.class,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(noChangelogScan,
                        newJobContextForRoot(noChangelogScan, true, Collections.emptySet())));
        Assertions.assertEquals(IvmFailureReason.CHANGELOG_NOT_ENABLED, exception.getFailureReason());
        Assertions.assertTrue(exception.getMessage().contains("no_changelog"));
    }

    @Test
    void testBaseTableWithCcrBinlogThrowsIvmException() {
        OlapTable ccrBinlogTable = PlanConstructor.newOlapTable(17, "ccr_binlog", 0, KeysType.DUP_KEYS);
        ccrBinlogTable.getBinlogConfig().setEnable(true);
        LogicalOlapScan ccrBinlogScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), ccrBinlogTable, ImmutableList.of("db"));

        IvmException exception = Assertions.assertThrows(IvmException.class,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(ccrBinlogScan,
                        newJobContextForRoot(ccrBinlogScan, true, Collections.emptySet())));
        Assertions.assertEquals(IvmFailureReason.CHANGELOG_NOT_ENABLED, exception.getFailureReason());
        Assertions.assertTrue(exception.getMessage().contains("changelog is not enabled"));
    }

    @Test
    void testExcludedTableWithoutChangelogDoesNotThrowChangelogException() {
        OlapTable aggTable = newAggKeyOlapTableWithBoundDb(16, "excluded_no_changelog", "test");
        LogicalOlapScan aggScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), aggTable, ImmutableList.of("test"));

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(aggScan, newJobContextForRoot(aggScan, true,
                Collections.singleton(new TableNameInfo("internal", "test", "excluded_no_changelog"))));

        Assertions.assertInstanceOf(LogicalProject.class, result);
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, result.getOutput().get(0).getName());
    }

    @Test
    void testUnsupportedPlanNodeThrows() {
        LogicalSort<Plan> sort = new LogicalSort<>(ImmutableList.of(), scan);

        assertIvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(sort, newJobContext(true)));
    }

    @Test
    void testUnsupportedNodeAsChildThrows() {
        Slot slot = scan.getOutput().get(0);
        LogicalSort<Plan> sort = new LogicalSort<>(ImmutableList.of(), scan);
        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(slot), sort);

        assertIvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(project, newJobContext(true)));
    }

    @Test
    void testSubQueryAliasPassesThroughNormalize() {
        LogicalSubQueryAlias<LogicalOlapScan> alias = new LogicalSubQueryAlias<>("alias_t", scan);

        JobContext jobContext = newJobContextForRoot(alias, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(alias, jobContext);

        Assertions.assertInstanceOf(LogicalSubQueryAlias.class, result);
        LogicalSubQueryAlias<?> rewrittenAlias = (LogicalSubQueryAlias<?>) result;
        Assertions.assertEquals("alias_t", rewrittenAlias.getAlias());
        Assertions.assertInstanceOf(LogicalProject.class, rewrittenAlias.child());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rewrittenAlias.getOutput().get(0).getName());

        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertTrue(rewriteResult.isDeterministic(rewrittenAlias.getOutput().get(0)));
        Assertions.assertEquals(Boolean.TRUE,
                rewriteResult.getRowIdDeterminism().get(rewrittenAlias.getOutput().get(0)));
    }

    @Test
    void testNestedSubQueryAliasPassesThroughNormalize() {
        LogicalSubQueryAlias<LogicalOlapScan> innerAlias = new LogicalSubQueryAlias<>("inner_t", scan);
        LogicalSubQueryAlias<LogicalSubQueryAlias<LogicalOlapScan>> outerAlias =
                new LogicalSubQueryAlias<>("outer_t", innerAlias);

        JobContext jobContext = newJobContextForRoot(outerAlias, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(outerAlias, jobContext);

        Assertions.assertInstanceOf(LogicalSubQueryAlias.class, result);
        LogicalSubQueryAlias<?> rewrittenOuterAlias = (LogicalSubQueryAlias<?>) result;
        Assertions.assertEquals("outer_t", rewrittenOuterAlias.getAlias());
        Assertions.assertInstanceOf(LogicalSubQueryAlias.class, rewrittenOuterAlias.child());
        LogicalSubQueryAlias<?> rewrittenInnerAlias = (LogicalSubQueryAlias<?>) rewrittenOuterAlias.child();
        Assertions.assertEquals("inner_t", rewrittenInnerAlias.getAlias());
        Assertions.assertInstanceOf(LogicalProject.class, rewrittenInnerAlias.child());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rewrittenOuterAlias.getOutput().get(0).getName());
    }

    @Test
    void testCteConsumerIsNotSupported() {
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(PlanConstructor.getNextRelationId(), new CTEId(1),
                "cte", scan);

        assertIvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(consumer, newJobContextForRoot(consumer, true)));
    }

    @Test
    void testNormalizeRulePublishesTheNormalizedPlan() {
        // The normalizer only builds the plan; the normalize rule records it on the statement's rewrite
        // result, and does so for both table models. The fixture is a duplicate-key table, which the rule
        // judges as the detail model, whose normalized plan is the query itself.
        JobContext jobContext = newJobContext(true);
        Plan result = new IvmNormalizeMTMV().rewriteRoot(scan, jobContext);

        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertTrue(rewriteResult.isNormalizeRewritten());
        Assertions.assertSame(result, rewriteResult.getNormalizedPlan());
        Assertions.assertSame(scan, result);
    }

    @Test
    void testIdempotencyGuardSkipsSecondRewrite() {
        JobContext jobContext = newJobContext(true);
        Plan firstResult = new IvmNormalizeUniqKeysMTMV().normalize(scan, jobContext);
        // The caller publishes the result, and that is also what marks the statement rewritten: the
        // re-entry the guard is about can only happen after it.
        jobContext.getCascadesContext().getOrCreateIvmRewriteResult().setNormalizeRewritten(true);
        // Second rewrite on the same CascadesContext should return root unchanged
        Plan secondResult = new IvmNormalizeUniqKeysMTMV().normalize(firstResult, jobContext);
        Assertions.assertSame(firstResult, secondResult);
    }

    // ======================== Aggregate tests ========================

    /**
     * Builds a normalized aggregate: Aggregate(groupBy=[idSlot], output=[idSlot, Alias(Sum(nameSlot))])
     * over the DUP_KEYS scan. This is the shape NormalizeAggregate produces.
     */
    private LogicalAggregate<Plan> buildGroupedAgg() {
        // scan has: id (INT), name (STRING)
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Alias sumAlias = new Alias(new Sum(nameSlot), "sum_name");
        List<Expression> groupBy = ImmutableList.of(idSlot);
        List<NamedExpression> outputs = ImmutableList.of(idSlot, sumAlias);
        return new LogicalAggregate<>(groupBy, outputs, true, java.util.Optional.empty(), scan);
    }

    /**
     * Builds a scalar aggregate (no GROUP BY): Aggregate(groupBy=[], output=[Alias(Count())])
     */
    private LogicalAggregate<Plan> buildScalarAgg() {
        Alias countAlias = new Alias(new Count(), "cnt");
        List<Expression> groupBy = ImmutableList.of();
        List<NamedExpression> outputs = ImmutableList.of(countAlias);
        return new LogicalAggregate<>(groupBy, outputs, true, java.util.Optional.empty(), scan);
    }

    @Test
    void testGroupedAggInjectsRowIdAndHiddenColumns() {
        LogicalAggregate<Plan> agg = buildGroupedAgg();
        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        // Result is a Project wrapping the modified Aggregate
        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> topProject = (LogicalProject<?>) result;
        Assertions.assertInstanceOf(LogicalAggregate.class, topProject.child());

        // Top project outputs: [row_id, id, sum_name, __DORIS_IVM_AGG_COUNT_COL__, hidden_0_COUNT]
        // SUM no longer has hidden SUM column (visible stores the sum); only hidden COUNT remains
        List<String> outputNames = topProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, outputNames.get(0));
        Assertions.assertEquals("id", outputNames.get(1));
        Assertions.assertEquals("sum_name", outputNames.get(2));
        Assertions.assertEquals(Column.IVM_AGG_COUNT_COL, outputNames.get(3));
        Assertions.assertEquals(IvmUtil.ivmAggHiddenColumnName(0, "COUNT"), outputNames.get(4));
        Assertions.assertEquals(5, outputNames.size());

        // The single INT group key is an eligible key type, so the row-id is the key itself
        // (no hash) and is NULL exactly when the key is NULL.
        Alias rowIdAlias = (Alias) topProject.getProjects().get(0);
        Assertions.assertSame(scan.getOutput().get(0), rowIdAlias.child());

        // IvmRewriteResult has aggMeta
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        IvmAggMeta aggMeta = rewriteResult.getAggMeta();
        Assertions.assertNotNull(aggMeta);
        Assertions.assertFalse(aggMeta.isScalarAgg());
        Assertions.assertEquals(1, aggMeta.getGroupKeySlots().size());
        Assertions.assertEquals("id", aggMeta.getGroupKeySlots().get(0).getName());
        Assertions.assertEquals(Column.IVM_AGG_COUNT_COL, aggMeta.getGroupCountSlot().getName());

        // One agg target: SUM
        Assertions.assertEquals(1, aggMeta.getAggTargets().size());
        IvmAggTarget target = aggMeta.getAggTargets().get(0);
        Assertions.assertEquals(0, target.getOrdinal());
        Assertions.assertEquals(IvmAggFunctionKind.SUM, target.getFunctionKind());
        Assertions.assertEquals("sum_name", target.getVisibleSlot().getName());
        Assertions.assertFalse(target.getHiddenStateSlots().containsKey(IvmAggStateKey.SUM));
        Assertions.assertNotNull(target.getHiddenStateSlot(IvmAggStateKey.COUNT));

        // Row-id determinism: grouped agg → deterministic
        Assertions.assertTrue(rewriteResult.isDeterministic(rowIdAlias.toSlot()));
    }

    /**
     * Builds {@code Project(id, f(aggOutput)) → Aggregate(id, aggOutput)}: the aggregate output only
     * feeds an upper expression, which is the shape that made the visible aggregate column disappear
     * from the MV ({@code SELECT id, SUM(name) * 100}).
     */
    private LogicalProject<Plan> buildProjectedAggExpr(Alias aggAlias, Alias secondAggAlias,
            Alias exprAlias) {
        Slot idSlot = scan.getOutput().get(0);
        List<NamedExpression> aggOutputs = secondAggAlias == null
                ? ImmutableList.of(idSlot, aggAlias)
                : ImmutableList.of(idSlot, aggAlias, secondAggAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(idSlot), aggOutputs, true, java.util.Optional.empty(), scan);
        return new LogicalProject<>(ImmutableList.of(idSlot, exprAlias), agg);
    }

    @Test
    void testDroppedVisibleAggColumnGetsMaterializedStateCarrier() {
        Slot nameSlot = scan.getOutput().get(1);
        // SELECT id, SUM(name) * 100 AS s100 FROM t GROUP BY id
        Alias sumAlias = new Alias(new Sum(nameSlot), "sum(name)");
        Alias s100 = new Alias(new org.apache.doris.nereids.trees.expressions.Multiply(
                sumAlias.toSlot(), new IntegerLiteral(100)), "s100");
        LogicalProject<Plan> project = buildProjectedAggExpr(sumAlias, null, s100);

        JobContext jobContext = newJobContextForRoot(project, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(project, jobContext);

        String carrierName = IvmUtil.ivmAggHiddenColumnName(0, "SUM");
        List<String> outputNames = result.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(outputNames.contains(carrierName), "outputs=" + outputNames);
        Assertions.assertFalse(outputNames.contains(sumAlias.toSlot().getName()));

        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertEquals(1, aggMeta.getAggTargets().size());
        IvmAggTarget target = aggMeta.getAggTargets().get(0);
        Assertions.assertEquals(carrierName, target.getValueStateColumnName());
        Assertions.assertNotNull(target.getValueStateSlot());
        Assertions.assertFalse(target.getHiddenStateSlots().containsKey(IvmAggStateKey.SUM));
        Assertions.assertNotNull(target.getHiddenStateSlot(IvmAggStateKey.COUNT));

        // The carrier is a bare pass-through of the aggregate's visible output, so the merge result
        // apply computes for that column is exactly the state the MV stores.
        Alias carrier = ((LogicalProject<?>) result).getProjects().stream()
                .filter(Alias.class::isInstance)
                .map(Alias.class::cast)
                .filter(alias -> carrierName.equals(alias.getName()))
                .findFirst()
                .get();
        Assertions.assertEquals(sumAlias.toSlot(), carrier.child());
    }

    @Test
    void testProjectedVisibleAggColumnKeepsCarryingItsOwnState() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        // SELECT id, SUM(name) AS s, SUM(name) * 100 AS s100 FROM t GROUP BY id: the visible SUM column
        // is projected, so it carries the state itself and no hidden SUM carrier is added.
        Alias sumAlias = new Alias(new Sum(nameSlot), "s");
        Alias s100 = new Alias(new org.apache.doris.nereids.trees.expressions.Multiply(
                sumAlias.toSlot(), new IntegerLiteral(100)), "s100");
        LogicalProject<Plan> project = buildProjectedAggExpr(sumAlias, null, s100)
                .withProjects(ImmutableList.of(idSlot, sumAlias.toSlot(), s100));

        JobContext jobContext = newJobContextForRoot(project, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(project, jobContext);

        List<String> outputNames = result.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "SUM")),
                "outputs=" + outputNames);

        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        IvmAggTarget target = aggMeta.getAggTargets().get(0);
        // The projected column is the state column itself, so apply reads it under the same name.
        Assertions.assertEquals("s", target.getValueStateColumnName());
    }

    @Test
    void testReusedHiddenStateFollowsDroppedVisibleColumnOntoItsCarrier() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        // SELECT id, SUM(name) * 100 AS s100, AVG(name) * 2 AS a2 FROM t GROUP BY id: AVG's hidden SUM
        // state reuses the visible SUM column (column pool), which the upper expressions then drop, so
        // AVG must follow that column onto the single materialized carrier.
        Alias sumAlias = new Alias(new Sum(nameSlot), "sum(name)");
        Alias avgAlias = new Alias(new Avg(nameSlot), "avg(name)");
        Alias s100 = new Alias(new org.apache.doris.nereids.trees.expressions.Multiply(
                sumAlias.toSlot(), new IntegerLiteral(100)), "s100");
        Alias a2 = new Alias(new org.apache.doris.nereids.trees.expressions.Multiply(
                avgAlias.toSlot(), new IntegerLiteral(2)), "a2");
        LogicalProject<Plan> project = buildProjectedAggExpr(sumAlias, avgAlias, s100);
        project = project.withProjects(ImmutableList.of(idSlot, s100, a2));

        JobContext jobContext = newJobContextForRoot(project, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(project, jobContext);

        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertEquals(2, aggMeta.getAggTargets().size());
        IvmAggTarget sumTarget = aggMeta.getAggTargets().get(0);
        IvmAggTarget avgTarget = aggMeta.getAggTargets().get(1);
        Assertions.assertEquals(IvmUtil.ivmAggHiddenColumnName(0, "SUM"), sumTarget.getValueStateColumnName());
        Assertions.assertEquals(sumTarget.getValueStateSlot().getExprId(),
                avgTarget.getHiddenStateSlot(IvmAggStateKey.SUM).getExprId());
        // AVG's hidden COUNT still shares the SUM target's hidden COUNT column.
        Assertions.assertEquals(sumTarget.getHiddenStateSlot(IvmAggStateKey.COUNT).getExprId(),
                avgTarget.getHiddenStateSlot(IvmAggStateKey.COUNT).getExprId());

        // Both targets share one carrier column, so the MV gains exactly one column for the SUM state.
        Assertions.assertEquals(1, result.getOutput().stream()
                .filter(slot -> slot.getName().equals(IvmUtil.ivmAggHiddenColumnName(0, "SUM")))
                .count());
    }

    /** Hidden aggregate columns of the normalized plan output, in plan order. */
    private List<String> hiddenAggColumnNames(Plan normalizedPlan) {
        String aggPrefix = Column.IVM_HIDDEN_COLUMN_PREFIX + "AGG_";
        return normalizedPlan.getOutput().stream()
                .map(Slot::getName)
                .filter(name -> name.startsWith(aggPrefix))
                .collect(Collectors.toList());
    }

    @Test
    void testWrappedAggStateCarriersPerFunction() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        List<String> groupCount = ImmutableList.of(Column.IVM_AGG_COUNT_COL);

        // Every wrapped shape materializes exactly the state its apply stage merges: the column
        // carrying the aggregate's own value when the upper expression drops the visible column,
        // and always the hidden state columns (a hidden state column is hidden-named, so it reaches
        // the MV without help). AVG, BITMAP_UNION_COUNT and COUNT(*) derive the visible value from
        // hidden state or from the group count, so wrapping them adds nothing.
        List<Pair<AggregateFunction, List<String>>> shapes = ImmutableList.of(
                Pair.of(new Sum(nameSlot), concat(groupCount,
                        IvmUtil.ivmAggHiddenColumnName(0, "COUNT"), IvmUtil.ivmAggHiddenColumnName(0, "SUM"))),
                Pair.of(new Count(nameSlot), concat(groupCount,
                        IvmUtil.ivmAggHiddenColumnName(0, "COUNT"))),
                // MIN/MAX no longer carry their old value in the visible column: the top-K state
                // holds the list and a separate bound column, so dropping the visible column
                // adds no carrier.
                Pair.of(new Min(nameSlot), concat(groupCount,
                        IvmUtil.ivmAggHiddenColumnName(0, "COUNT"),
                        IvmUtil.ivmAggHiddenColumnName(0, "MIN_TOPK"),
                        IvmUtil.ivmAggHiddenColumnName(0, "MIN_TOPK_BOUND"))),
                Pair.of(new Max(nameSlot), concat(groupCount,
                        IvmUtil.ivmAggHiddenColumnName(0, "COUNT"),
                        IvmUtil.ivmAggHiddenColumnName(0, "MAX_TOPK"),
                        IvmUtil.ivmAggHiddenColumnName(0, "MAX_TOPK_BOUND"))),
                Pair.of(new CollectList(nameSlot), concat(groupCount,
                        IvmUtil.ivmAggHiddenColumnName(0, "COLLECT_LIST"))),
                Pair.of(new BitmapUnion(new BitmapFromString(nameSlot)), concat(groupCount,
                        IvmUtil.ivmAggHiddenColumnName(0, "BITMAP_UNION"))),
                Pair.of(new Avg(nameSlot), concat(groupCount,
                        IvmUtil.ivmAggHiddenColumnName(0, "SUM"), IvmUtil.ivmAggHiddenColumnName(0, "COUNT"))),
                Pair.of(new BitmapUnionCount(new BitmapFromString(nameSlot)), concat(groupCount,
                        IvmUtil.ivmAggHiddenColumnName(0, "BITMAP_UNION"))),
                Pair.of(new Count(), groupCount));

        for (Pair<AggregateFunction, List<String>> shape : shapes) {
            AggregateFunction function = shape.first;
            Alias aggAlias = new Alias(function, "wrapped");
            Alias exprAlias = new Alias(new org.apache.doris.nereids.trees.expressions.Multiply(
                    aggAlias.toSlot(), new IntegerLiteral(100)), "out");
            LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                    ImmutableList.of(idSlot), ImmutableList.of(idSlot, aggAlias), true,
                    java.util.Optional.empty(), scan);
            LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(idSlot, exprAlias), agg);

            Plan result = new IvmNormalizeUniqKeysMTMV().normalize(project, newJobContextForRoot(project, true));
            Assertions.assertEquals(shape.second, hiddenAggColumnNames(result),
                    "unexpected hidden layout for wrapped " + function.getName());
        }
    }

    private List<String> concat(List<String> head, String... tail) {
        return ImmutableList.<String>builder().addAll(head).add(tail).build();
    }

    @Test
    void testWrappedScalarAggMaterializesStateCarrier() {
        Slot nameSlot = scan.getOutput().get(1);
        // SELECT SUM(name) * 100 FROM t — no GROUP BY.
        Alias sumAlias = new Alias(new Sum(nameSlot), "sum(name)");
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(), ImmutableList.of(sumAlias), true, java.util.Optional.empty(), scan);
        Alias s100 = new Alias(new org.apache.doris.nereids.trees.expressions.Multiply(
                sumAlias.toSlot(), new IntegerLiteral(100)), "s100");
        LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(s100), agg);

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(project, newJobContextForRoot(project, true));

        Assertions.assertEquals(ImmutableList.of(Column.IVM_AGG_COUNT_COL,
                        IvmUtil.ivmAggHiddenColumnName(0, "COUNT"),
                        IvmUtil.ivmAggHiddenColumnName(0, "SUM")),
                hiddenAggColumnNames(result));
    }

    @Test
    void testRefreshLayoutComesFromTheMvSchema() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        // SELECT id, SUM(name) * 100 AS s100 FROM t GROUP BY id, refreshed as an existing MV.
        Alias sumAlias = new Alias(new Sum(nameSlot), "sum(name)");
        Alias s100 = new Alias(new org.apache.doris.nereids.trees.expressions.Multiply(
                sumAlias.toSlot(), new IntegerLiteral(100)), "s100");
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(idSlot), ImmutableList.of(idSlot, sumAlias), true,
                java.util.Optional.empty(), scan);
        LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(idSlot, s100), agg);
        String carrierName = IvmUtil.ivmAggHiddenColumnName(0, "SUM");

        // An MV that has the carrier keeps it: the observable output and state column do not change.
        MTMV layoutWithCarrier = Mockito.mock(MTMV.class);
        Mockito.when(layoutWithCarrier.getColumn(carrierName)).thenReturn(new Column());
        Plan withCarrier = new IvmNormalizeUniqKeysMTMV().normalize(project,
                newJobContextForRoot(project, true, Collections.emptySet(),
                        java.util.Optional.of(IvmRewriteContext.normalize(layoutWithCarrier))));
        Assertions.assertTrue(withCarrier.getOutput().stream()
                .anyMatch(slot -> carrierName.equals(slot.getName())));

        // An MV without it owns which columns exist, so the refresh must not add one the MV does not
        // have; apply then reads the MV's own visible column instead.
        MTMV layoutWithoutCarrier = Mockito.mock(MTMV.class);
        Mockito.when(layoutWithoutCarrier.getColumn(carrierName)).thenReturn(null);
        Plan withoutCarrier = new IvmNormalizeUniqKeysMTMV().normalize(project,
                newJobContextForRoot(project, true, Collections.emptySet(),
                        java.util.Optional.of(IvmRewriteContext.normalize(layoutWithoutCarrier))));
        Assertions.assertFalse(withoutCarrier.getOutput().stream()
                .anyMatch(slot -> carrierName.equals(slot.getName())));
    }

    @Test
    void testRepeatUnderAggregateDoesNotOwnRowId() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        LogicalRepeat<Plan> repeat = new LogicalRepeat<>(
                ImmutableList.of(ImmutableList.of(idSlot, nameSlot), ImmutableList.of(idSlot), ImmutableList.of()),
                ImmutableList.of(idSlot, nameSlot),
                RepeatType.GROUPING_SETS,
                scan);
        LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(idSlot, nameSlot), repeat);
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(idSlot, nameSlot),
                ImmutableList.of(idSlot, nameSlot, countAlias),
                true,
                java.util.Optional.of(repeat),
                project);

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, newJobContextForRoot(agg, true));

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> topProject = (LogicalProject<?>) result;
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, topProject.getOutput().get(0).getName());
        Assertions.assertInstanceOf(LogicalAggregate.class, topProject.child());
        LogicalAggregate<?> normalizedAgg = (LogicalAggregate<?>) topProject.child();
        Assertions.assertTrue(normalizedAgg.getSourceRepeat().isPresent());
        LogicalRepeat<?> normalizedRepeat = normalizedAgg.getSourceRepeat().get();
        Assertions.assertFalse(normalizedRepeat.getOutput().stream()
                .anyMatch(slot -> Column.IVM_ROW_ID_COL.equals(slot.getName())));
    }

    @Test
    void testScalarAggRowIdIsZeroConstant() {
        LogicalAggregate<Plan> agg = buildScalarAgg();
        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> topProject = (LogicalProject<?>) result;

        // row-id is TinyIntLiteral(0) for scalar agg
        Alias rowIdAlias = (Alias) topProject.getProjects().get(0);
        Assertions.assertInstanceOf(TinyIntLiteral.class, rowIdAlias.child());
        Assertions.assertEquals((byte) 0, ((TinyIntLiteral) rowIdAlias.child()).getValue());

        // IvmAggMeta: scalar, no group keys
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        IvmAggMeta aggMeta = rewriteResult.getAggMeta();
        Assertions.assertTrue(aggMeta.isScalarAgg());
        Assertions.assertTrue(aggMeta.getGroupKeySlots().isEmpty());
        Assertions.assertEquals(1, aggMeta.getAggTargets().size());
        Assertions.assertEquals(IvmAggFunctionKind.COUNT, aggMeta.getAggTargets().get(0).getFunctionKind());
        Assertions.assertTrue(aggMeta.getAggTargets().get(0).isCountStar());
        Assertions.assertTrue(aggMeta.getAggTargets().get(0).getExprArgs().isEmpty());

        // Row-id determinism: scalar agg → non-deterministic
        Assertions.assertFalse(rewriteResult.isDeterministic(topProject.getOutput().get(0)));
        Assertions.assertEquals(Boolean.FALSE,
                rewriteResult.getRowIdDeterminism().get(topProject.getOutput().get(0)));
    }

    @Test
    void testMultipleAggFunctionsProduceCorrectHiddenColumns() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        // SELECT id, COUNT(*), SUM(name), AVG(name) GROUP BY id
        Alias countStarAlias = new Alias(new Count(), "cnt");
        Alias sumAlias = new Alias(new Sum(nameSlot), "s");
        Alias avgAlias = new Alias(new Avg(nameSlot), "a");

        List<Expression> groupBy = ImmutableList.of(idSlot);
        List<NamedExpression> outputs = ImmutableList.of(
                idSlot, countStarAlias, sumAlias, avgAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                groupBy, outputs, true, java.util.Optional.empty(), scan);

        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        IvmAggMeta aggMeta = rewriteResult.getAggMeta();
        Assertions.assertEquals(3, aggMeta.getAggTargets().size());

        // ordinal 0: COUNT(*) → no hidden columns
        IvmAggTarget t0 = aggMeta.getAggTargets().get(0);
        Assertions.assertEquals(IvmAggFunctionKind.COUNT, t0.getFunctionKind());
        Assertions.assertTrue(t0.isCountStar());
        Assertions.assertEquals(0, t0.getHiddenStateSlots().size());

        // ordinal 1: SUM → hidden: COUNT only (no hidden SUM)
        IvmAggTarget t1 = aggMeta.getAggTargets().get(1);
        Assertions.assertEquals(IvmAggFunctionKind.SUM, t1.getFunctionKind());
        Assertions.assertEquals(1, t1.getHiddenStateSlots().size());
        Assertions.assertNotNull(t1.getHiddenStateSlot(IvmAggStateKey.COUNT));
        Assertions.assertFalse(t1.getHiddenStateSlots().containsKey(IvmAggStateKey.SUM));

        // ordinal 2: AVG → hidden: SUM, COUNT (both needed)
        IvmAggTarget t2 = aggMeta.getAggTargets().get(2);
        Assertions.assertEquals(IvmAggFunctionKind.AVG, t2.getFunctionKind());
        Assertions.assertEquals(2, t2.getHiddenStateSlots().size());

        // Verify hidden column naming in the project output
        LogicalProject<?> topProject = (LogicalProject<?>) result;
        Set<String> outputNames = topProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toSet());
        // Global group count
        Assertions.assertTrue(outputNames.contains(Column.IVM_AGG_COUNT_COL));
        // Per-agg hidden columns: COUNT(*) has none, SUM has only COUNT, AVG has SUM+COUNT
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "COUNT")));
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(1, "SUM")));
        Assertions.assertTrue(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(1, "COUNT")));
        // AVG reuses the pooled columns: hidden SUM reuses the visible SUM column (s), hidden
        // COUNT reuses SUM's hidden COUNT column — no new AVG-specific hidden columns
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(2, "SUM")));
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(2, "COUNT")));
        Assertions.assertEquals("s", t2.getHiddenStateSlot(IvmAggStateKey.SUM).getName());
        Assertions.assertEquals(IvmUtil.ivmAggHiddenColumnName(1, "COUNT"),
                t2.getHiddenStateSlot(IvmAggStateKey.COUNT).getName());
    }

    @Test
    void testCountExprProducesCountExprType() {
        Slot nameSlot = scan.getOutput().get(1);
        Alias countExprAlias = new Alias(new Count(nameSlot), "cnt_name");
        List<NamedExpression> outputs = ImmutableList.of(countExprAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(), outputs, true, java.util.Optional.empty(), scan);

        JobContext jobContext = newJobContextForRoot(agg, true);
        new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertEquals(IvmAggFunctionKind.COUNT, aggMeta.getAggTargets().get(0).getFunctionKind());
        Assertions.assertFalse(aggMeta.getAggTargets().get(0).isCountStar());
        Assertions.assertEquals(1, aggMeta.getAggTargets().get(0).getExprArgs().size());
    }

    @Test
    void testAggUnderFilterThrows() {
        LogicalAggregate<Plan> agg = buildGroupedAgg();
        LogicalFilter<Plan> filter = new LogicalFilter<>(
                ImmutableSet.of(BooleanLiteral.TRUE), agg);

        assertIvmException(IvmFailureReason.AGG_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(filter, newJobContextForRoot(filter, true)));
    }

    @Test
    void testDistinctAggThrows() {
        Slot nameSlot = scan.getOutput().get(1);
        Alias distinctCount = new Alias(new Count(true, nameSlot), "cnt_distinct");
        List<NamedExpression> outputs = ImmutableList.of(distinctCount);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(), outputs, true, java.util.Optional.empty(), scan);

        assertIvmException(IvmFailureReason.AGG_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(agg, newJobContextForRoot(agg, true)));
    }

    @Test
    void testUnsupportedAggFunctionThrows() {
        Slot nameSlot = scan.getOutput().get(1);
        Alias anyValAlias = new Alias(new AnyValue(nameSlot), "av");
        List<NamedExpression> outputs = ImmutableList.of(anyValAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(), outputs, true, java.util.Optional.empty(), scan);

        assertIvmException(IvmFailureReason.AGG_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(agg, newJobContextForRoot(agg, true)));
    }

    @Test
    void testMinAggProducesMinAndCountHiddenColumns() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Alias minAlias = new Alias(new Min(nameSlot), "mn");
        List<Expression> groupBy = ImmutableList.of(idSlot);
        List<NamedExpression> outputs = ImmutableList.of(idSlot, minAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                groupBy, outputs, true, java.util.Optional.empty(), scan);

        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        // Normalization should succeed; no hidden MIN column, but the COUNT and MIN_TOPK state
        // columns plus its derived bound column.
        Assertions.assertInstanceOf(LogicalProject.class, result);
        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertNotNull(aggMeta);
        Assertions.assertEquals(1, aggMeta.getAggTargets().size());
        IvmAggTarget target = aggMeta.getAggTargets().get(0);
        Assertions.assertEquals(IvmAggFunctionKind.MIN, target.getFunctionKind());
        Assertions.assertNotNull(target.getHiddenStateSlot(IvmAggStateKey.COUNT));
        Assertions.assertNotNull(target.getHiddenStateSlot(IvmAggStateKey.MIN_TOPK));
        Assertions.assertNotNull(target.getHiddenStateSlot(IvmAggStateKey.MIN_TOPK_BOUND));

        LogicalProject<?> topProject = (LogicalProject<?>) result;
        Set<String> outputNames = topProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toSet());
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "MIN")));
        Assertions.assertTrue(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "COUNT")));
        Assertions.assertTrue(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "MIN_TOPK")));
        Assertions.assertTrue(outputNames.contains(
                IvmUtil.ivmAggHiddenColumnName(0, "MIN_TOPK_BOUND")));
        // The extreme-only mode does not use the bound, so its state column is a typed NULL.
        Assertions.assertInstanceOf(NullLiteral.class,
                ((Alias) projectOutput(topProject, IvmUtil.ivmAggHiddenColumnName(0,
                        "MIN_TOPK_BOUND"))).child());
    }

    @Test
    void testBoundIsDerivedFromTheTopKArray() {
        IvmRewriteContext rewriteContext = IvmRewriteContext.create("test_mtmv");
        rewriteContext.setMinMaxTopK(8L);
        LogicalAggregate<Plan> agg = minAgg(scan);
        JobContext jobContext = newJobContextForRoot(agg, true, Collections.emptySet(),
                Optional.of(rewriteContext));
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        // A full refresh initializes the bound from the array it just built: an array shorter than
        // K is complete (NULL bound), otherwise its K-th value is the truncation point.
        NamedExpression boundOutput = projectOutput((LogicalProject<?>) result,
                IvmUtil.ivmAggHiddenColumnName(0, "MIN_TOPK_BOUND"));
        Assertions.assertTrue(boundOutput.anyMatch(node -> node instanceof CaseWhen));
        Assertions.assertTrue(boundOutput.anyMatch(node -> node instanceof Cardinality));
        Assertions.assertTrue(boundOutput.anyMatch(node -> node instanceof ElementAt));
    }

    private static NamedExpression projectOutput(LogicalProject<?> project, String name) {
        return project.getProjects().stream()
                .filter(output -> name.equals(output.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("missing project output " + name));
    }

    @Test
    void testMaxAggProducesMaxAndTopKHiddenColumns() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Alias maxAlias = new Alias(new Max(nameSlot), "mx");
        List<Expression> groupBy = ImmutableList.of(idSlot);
        List<NamedExpression> outputs = ImmutableList.of(idSlot, maxAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                groupBy, outputs, true, java.util.Optional.empty(), scan);

        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertNotNull(aggMeta);
        Assertions.assertEquals(1, aggMeta.getAggTargets().size());
        IvmAggTarget target = aggMeta.getAggTargets().get(0);
        Assertions.assertEquals(IvmAggFunctionKind.MAX, target.getFunctionKind());
        Assertions.assertNotNull(target.getHiddenStateSlot(IvmAggStateKey.COUNT));
        Assertions.assertNotNull(target.getHiddenStateSlot(IvmAggStateKey.MAX_TOPK));
        Assertions.assertNotNull(target.getHiddenStateSlot(IvmAggStateKey.MAX_TOPK_BOUND));

        LogicalProject<?> topProject = (LogicalProject<?>) result;
        Set<String> outputNames = topProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toSet());
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "MAX")));
        Assertions.assertTrue(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "COUNT")));
        Assertions.assertTrue(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "MAX_TOPK")));
        Assertions.assertTrue(outputNames.contains(
                IvmUtil.ivmAggHiddenColumnName(0, "MAX_TOPK_BOUND")));
        // The extreme-only mode does not use the bound, so its state column is a typed NULL.
        Assertions.assertInstanceOf(NullLiteral.class,
                ((Alias) projectOutput(topProject, IvmUtil.ivmAggHiddenColumnName(0,
                        "MAX_TOPK_BOUND"))).child());
    }

    @Test
    void testMinMaxCapacityAutoSelectsExtremeModeForAppendOnlyPlan() {
        // The fixture table is DUP with a changelog and the plan has no join: the extreme alone is
        // enough, so normalize resolves 0 instead of the default capacity.
        LogicalAggregate<Plan> agg = minAgg(scan);
        IvmAggTarget target = normalizeMinAgg(agg, newJobContextForRoot(agg, true));
        Assertions.assertEquals(0, target.getMinMaxTopK());
    }

    @Test
    void testMinMaxCapacityUsesExplicitProperty() {
        IvmRewriteContext rewriteContext = IvmRewriteContext.create("test_mtmv");
        rewriteContext.setMinMaxTopK(5L);
        LogicalAggregate<Plan> agg = minAgg(scan);
        JobContext jobContext = newJobContextForRoot(agg, true, Collections.emptySet(),
                Optional.of(rewriteContext));
        IvmAggTarget target = normalizeMinAgg(agg, jobContext);
        Assertions.assertEquals(5, target.getMinMaxTopK());
        Assertions.assertEquals(Long.valueOf(5L), rewriteContext.getResolvedMinMaxTopK());
    }

    @Test
    void testMinMaxCapacityUsesDefaultForNonAppendOnlyPlan() {
        // A merge-on-write base table emits retractions in its changelog, so deleting the current
        // extreme must stay derivable: the default capacity is used.
        OlapTable mowTable = PlanConstructor.newOlapTable(60, "minmax_mow", 0, KeysType.UNIQUE_KEYS);
        TableProperty tableProperty = new TableProperty(new java.util.HashMap<>());
        tableProperty.setEnableUniqueKeyMergeOnWrite(true);
        mowTable.setTableProperty(tableProperty);
        enableChangelog(mowTable);
        LogicalOlapScan mowScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mowTable, ImmutableList.of("db"));

        LogicalAggregate<Plan> agg = minAgg(mowScan);
        IvmAggTarget target = normalizeMinAgg(agg, newJobContextForRoot(agg, true));
        Assertions.assertEquals(IvmUtil.DEFAULT_MINMAX_TOP_K, target.getMinMaxTopK());
    }

    private LogicalAggregate<Plan> minAgg(LogicalOlapScan source) {
        Slot idSlot = source.getOutput().get(0);
        Slot nameSlot = source.getOutput().get(1);
        return new LogicalAggregate<>(ImmutableList.of(idSlot),
                ImmutableList.of(idSlot, new Alias(new Min(nameSlot), "mn")), true,
                java.util.Optional.empty(), source);
    }

    private IvmAggTarget normalizeMinAgg(LogicalAggregate<Plan> agg, JobContext jobContext) {
        new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);
        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertNotNull(aggMeta);
        Assertions.assertEquals(1, aggMeta.getAggTargets().size());
        return aggMeta.getAggTargets().get(0);
    }

    @Test
    void testBitmapAggProducesBitmapHiddenColumns() {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Expression bitmapExpr = new BitmapFromString(nameSlot);
        Alias bitmapUnionAlias = new Alias(new BitmapUnion(bitmapExpr), "bu");
        Alias bitmapUnionCountAlias = new Alias(new BitmapUnionCount(bitmapExpr), "buc");
        List<Expression> groupBy = ImmutableList.of(idSlot);
        List<NamedExpression> outputs = ImmutableList.of(idSlot, bitmapUnionAlias, bitmapUnionCountAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                groupBy, outputs, true, java.util.Optional.empty(), scan);

        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertNotNull(aggMeta);
        Assertions.assertEquals(2, aggMeta.getAggTargets().size());

        IvmAggTarget unionTarget = aggMeta.getAggTargets().get(0);
        Assertions.assertEquals(IvmAggFunctionKind.BITMAP_UNION, unionTarget.getFunctionKind());
        Assertions.assertTrue(unionTarget.getHiddenStateSlots().isEmpty());

        IvmAggTarget countTarget = aggMeta.getAggTargets().get(1);
        Assertions.assertEquals(IvmAggFunctionKind.BITMAP_UNION_COUNT, countTarget.getFunctionKind());
        Assertions.assertEquals(1, countTarget.getHiddenStateSlots().size());
        Assertions.assertNotNull(countTarget.getHiddenStateSlot(IvmAggStateKey.BITMAP_UNION));

        LogicalProject<?> topProject = (LogicalProject<?>) result;
        Set<String> outputNames = topProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toSet());
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "BITMAP_UNION")));
        // BITMAP_UNION_COUNT reuses the pooled BITMAP_UNION visible column (bu) as its hidden state
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(1, "BITMAP_UNION")));
        Assertions.assertEquals("bu", countTarget.getHiddenStateSlot(IvmAggStateKey.BITMAP_UNION).getName());
    }

    @Test
    void testBareGroupByWithoutAggFunctionsSucceeds() {
        Slot idSlot = scan.getOutput().get(0);
        // GROUP BY id with no aggregate functions — should produce only group-level count
        List<Expression> groupBy = ImmutableList.of(idSlot);
        List<NamedExpression> outputs = ImmutableList.of(idSlot);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                groupBy, outputs, true, java.util.Optional.empty(), scan);

        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        // Normalization should succeed with zero agg targets
        Assertions.assertInstanceOf(LogicalProject.class, result);
        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertNotNull(aggMeta);
        Assertions.assertEquals(0, aggMeta.getAggTargets().size());
        Assertions.assertNotNull(aggMeta.getGroupCountSlot());
        Assertions.assertFalse(aggMeta.isScalarAgg());

        // Output should contain: row_id, group key (id), hidden group count
        LogicalProject<?> topProject = (LogicalProject<?>) result;
        Set<String> outputNames = topProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toSet());
        Assertions.assertTrue(outputNames.contains(Column.IVM_ROW_ID_COL));
        Assertions.assertTrue(outputNames.contains(Column.IVM_AGG_COUNT_COL));
    }

    @Test
    void testExpressionAggArgumentAccepted() {
        // SUM(id + name) should be accepted — expression args are no longer rejected
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Expression addExpr = new org.apache.doris.nereids.trees.expressions.Add(idSlot, nameSlot);
        Alias sumAlias = new Alias(new Sum(addExpr), "sum_expr");

        List<Expression> groupBy = ImmutableList.of(idSlot);
        List<NamedExpression> outputs = ImmutableList.of(idSlot, sumAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                groupBy, outputs, true, java.util.Optional.empty(), scan);

        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        // Normalization should succeed
        Assertions.assertInstanceOf(LogicalProject.class, result);
        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertNotNull(aggMeta);
        Assertions.assertEquals(1, aggMeta.getAggTargets().size());

        IvmAggTarget target = aggMeta.getAggTargets().get(0);
        Assertions.assertEquals(IvmAggFunctionKind.SUM, target.getFunctionKind());
        // exprArgs should contain the Add expression, not a Slot
        Assertions.assertEquals(1, target.getExprArgs().size());
        Assertions.assertInstanceOf(org.apache.doris.nereids.trees.expressions.Add.class,
                target.getExprArgs().get(0));
    }

    @Test
    void testExpressionAggArgumentForMinMaxAccepted() {
        // MIN(id + name) and MAX(id + name) should be accepted
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Expression mulExpr = new org.apache.doris.nereids.trees.expressions.Multiply(idSlot, nameSlot);
        Alias minAlias = new Alias(new Min(mulExpr), "min_expr");
        Alias maxAlias = new Alias(new Max(mulExpr), "max_expr");

        List<Expression> groupBy = ImmutableList.of(idSlot);
        List<NamedExpression> outputs = ImmutableList.of(idSlot, minAlias, maxAlias);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                groupBy, outputs, true, java.util.Optional.empty(), scan);

        JobContext jobContext = newJobContextForRoot(agg, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        IvmAggMeta aggMeta = jobContext.getCascadesContext().getIvmRewriteResult().get().getAggMeta();
        Assertions.assertNotNull(aggMeta);
        Assertions.assertEquals(2, aggMeta.getAggTargets().size());

        IvmAggTarget minTarget = aggMeta.getAggTargets().get(0);
        Assertions.assertEquals(IvmAggFunctionKind.MIN, minTarget.getFunctionKind());
        Assertions.assertEquals(1, minTarget.getExprArgs().size());
        Assertions.assertInstanceOf(org.apache.doris.nereids.trees.expressions.Multiply.class,
                minTarget.getExprArgs().get(0));

        IvmAggTarget maxTarget = aggMeta.getAggTargets().get(1);
        Assertions.assertEquals(IvmAggFunctionKind.MAX, maxTarget.getFunctionKind());
        Assertions.assertEquals(1, maxTarget.getExprArgs().size());
        Assertions.assertInstanceOf(org.apache.doris.nereids.trees.expressions.Multiply.class,
                maxTarget.getExprArgs().get(0));
    }

    private JobContext newJobContext(boolean enableIvmNormalRewrite) {
        return newJobContextForScan(scan, enableIvmNormalRewrite);
    }

    @Test
    void testMowScanIdentityKeysWithUseFullKeys() {
        OlapTable mowTable = PlanConstructor.newOlapTable(30, "mow_uk", 0, KeysType.UNIQUE_KEYS);
        TableProperty tableProperty = new TableProperty(new java.util.HashMap<>());
        tableProperty.setEnableUniqueKeyMergeOnWrite(true);
        mowTable.setTableProperty(tableProperty);
        enableChangelog(mowTable);
        LogicalOlapScan mowScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mowTable, ImmutableList.of("db"));
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(
                ImmutableList.of(mowScan.getOutput().get(0), mowScan.getOutput().get(1)), mowScan);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        // MOW table key columns are (id, name); both survive to the sink output.
        Assertions.assertEquals(ImmutableList.of("id", "name"), keyNames);
    }

    @Test
    void testScanOfRowIdOnlyMvPassesStoredRowIdThrough() {
        // Base table is an IVM MV whose only key column is the row-id itself.
        OlapTable mvTable = newIvmMvOlapTable(40, "ivm_mv_rowid_only",
                ImmutableList.of(
                        new Column(Column.IVM_ROW_ID_COL, Type.LARGEINT, true, AggregateType.NONE, "0", ""),
                        new Column("v1", Type.INT, false, AggregateType.NONE, "0", "")));
        LogicalOlapScan mvScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mvTable, ImmutableList.of("db"));

        JobContext jobContext = newJobContextForScan(mvScan, true);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(mvScan, jobContext);

        // The injected row-id must be the stored row-id slot passed through, not a re-hash.
        LogicalProject<?> project = (LogicalProject<?>) result;
        Alias rowIdAlias = (Alias) project.getProjects().get(0);
        Assertions.assertInstanceOf(Slot.class, rowIdAlias.child(),
                "row-id of a row-id-only MV should be passed through, not hashed: " + rowIdAlias.child());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, ((Slot) rowIdAlias.child()).getName());
    }

    @Test
    void testJoinWithRowIdOnlyMvKeepsBaseTableRowIdAsIdentityKeyWithUseFullKeys() {
        // Left is an IVM MV whose only key column is the row-id itself; right is an
        // ordinary MOW table. Under the join, the left's base-table row-id must be
        // renamed and kept as an identity key for hash-collision protection.
        OlapTable mvTable = newIvmMvOlapTable(43, "ivm_mv_rowid_only_join",
                ImmutableList.of(
                        new Column(Column.IVM_ROW_ID_COL, Type.LARGEINT, true, AggregateType.NONE, "0", ""),
                        new Column("v1", Type.INT, false, AggregateType.NONE, "0", "")));
        LogicalOlapScan mvScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mvTable, ImmutableList.of("db"));
        OlapTable rightTable = PlanConstructor.newOlapTable(44, "mow_r", 1, KeysType.UNIQUE_KEYS);
        TableProperty rightProperty = new TableProperty(new java.util.HashMap<>());
        rightProperty.setEnableUniqueKeyMergeOnWrite(true);
        rightTable.setTableProperty(rightProperty);
        enableChangelog(rightTable);
        LogicalOlapScan rightScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), rightTable, ImmutableList.of("db"));
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(mvScan.getOutput().get(1), rightScan.getOutput().get(0))),
                ImmutableList.of(), mvScan, rightScan, JoinReorderContext.EMPTY);
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(
                ImmutableList.of(mvScan.getOutput().get(1),
                        rightScan.getOutput().get(0), rightScan.getOutput().get(1)), join);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        // The left's renamed base-table row-id leads the identity keys, followed by the
        // right table's (id, name) keys which are already in the sink output.
        Assertions.assertEquals(3, keyNames.size());
        String renamedRowIdName = Column.IVM_HIDDEN_COLUMN_PREFIX + "0" + Column.IVM_BASE_ROW_ID_COL_SUFFIX;
        Assertions.assertTrue(keyNames.get(0).contains(renamedRowIdName),
                "left base-table row-id should be renamed and kept as an identity key: " + keyNames);
        Assertions.assertEquals(ImmutableList.of("id", "name"), keyNames.subList(1, 3));
    }

    @Test
    void testJoinWithFullKeysMvKeepsBaseTableRowIdAsIdentityKeyWithUseFullKeys() {
        // Left is an IVM MV with keys (k1, row_id); right is an ordinary MOW table.
        // Under the join, the left's row-id key column is renamed and kept as an identity
        // key in addition to the business key k1.
        OlapTable mvTable = newIvmMvOlapTable(45, "ivm_mv_full_keys_join",
                ImmutableList.of(
                        new Column("k1", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column(Column.IVM_ROW_ID_COL, Type.LARGEINT, true, AggregateType.NONE, "0", ""),
                        new Column("v1", Type.INT, false, AggregateType.NONE, "0", "")));
        LogicalOlapScan mvScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mvTable, ImmutableList.of("db"));
        OlapTable rightTable = PlanConstructor.newOlapTable(46, "mow_r", 1, KeysType.UNIQUE_KEYS);
        TableProperty rightProperty = new TableProperty(new java.util.HashMap<>());
        rightProperty.setEnableUniqueKeyMergeOnWrite(true);
        rightTable.setTableProperty(rightProperty);
        enableChangelog(rightTable);
        LogicalOlapScan rightScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), rightTable, ImmutableList.of("db"));
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(mvScan.getOutput().get(0), rightScan.getOutput().get(0))),
                ImmutableList.of(), mvScan, rightScan, JoinReorderContext.EMPTY);
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(
                ImmutableList.of(mvScan.getOutput().get(0), mvScan.getOutput().get(2),
                        rightScan.getOutput().get(0), rightScan.getOutput().get(1)), join);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        // Left identity keys = [renamed row-id, k1]; right = [id, name].
        Assertions.assertEquals(4, keyNames.size());
        String renamedRowIdName = Column.IVM_HIDDEN_COLUMN_PREFIX + "0" + Column.IVM_BASE_ROW_ID_COL_SUFFIX;
        Assertions.assertTrue(keyNames.get(0).contains(renamedRowIdName),
                "left row-id should be renamed and kept as an identity key: " + keyNames);
        Assertions.assertEquals("k1", keyNames.get(1));
        Assertions.assertEquals(ImmutableList.of("id", "name"), keyNames.subList(2, 4));
    }

    @Test
    void testScanOfFullKeysMvExcludesAncestorRowIdFromIdentityKeys() {
        // Base table is an IVM MV with useFullKeys: keys = (k1, row_id).
        OlapTable mvTable = newIvmMvOlapTable(41, "ivm_mv_full_keys",
                ImmutableList.of(
                        new Column("k1", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column(Column.IVM_ROW_ID_COL, Type.LARGEINT, true, AggregateType.NONE, "0", ""),
                        new Column("v1", Type.INT, false, AggregateType.NONE, "0", "")));
        LogicalOlapScan mvScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mvTable, ImmutableList.of("db"));
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(
                ImmutableList.of(mvScan.getOutput().get(0)), mvScan);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        // The ancestor's row-id must not propagate into the cascading MV's identity keys.
        Assertions.assertEquals(ImmutableList.of("k1"), keyNames);
    }

    @Test
    void testChainedFullKeysMvsNeverAccumulateAncestorRowIds() {
        // Simulates mv1 (full keys) -> mv2 -> mv3 with all ivm_use_full_keys=true.
        // mv1 keys = (k1, k2, row_id); each downstream layer drops the row-id column from
        // its select output and must not re-introduce it into its own identity keys.
        OlapTable mv1 = newIvmMvOlapTable(42, "ivm_mv_chain_l1",
                ImmutableList.of(
                        new Column("k1", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column("k2", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column(Column.IVM_ROW_ID_COL, Type.LARGEINT, true, AggregateType.NONE, "0", ""),
                        new Column("v1", Type.INT, false, AggregateType.NONE, "0", "")));
        LogicalOlapScan mv1Scan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mv1, ImmutableList.of("db"));
        Slot k1 = mv1Scan.getOutput().get(0);
        Slot k2 = mv1Scan.getOutput().get(1);
        Slot v1 = mv1Scan.getOutput().get(3);
        // mv2: SELECT k1, k2, v1 FROM mv1  (row-id dropped from the visible output)
        LogicalProject<Plan> mv2Project = new LogicalProject<>(ImmutableList.of(k1, k2, v1), mv1Scan);
        // mv3: SELECT k1, k2, v1 FROM mv2
        LogicalProject<Plan> mv3Project = new LogicalProject<>(ImmutableList.of(k1, k2, v1), mv2Project);
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(ImmutableList.of(k1, k2, v1), mv3Project);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        // No ancestor row-id ever reaches the top layer's identity keys: only (k1, k2).
        Assertions.assertEquals(ImmutableList.of("k1", "k2"), keyNames);
        Assertions.assertFalse(keyNames.contains(Column.IVM_ROW_ID_COL),
                "chained MVs must not accumulate ancestor row-id columns: " + keyNames);
    }

    @Test
    void testDupScanIdentityKeyIsRowLsnWithUseFullKeys() {
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(
                ImmutableList.of(scan.getOutput().get(0), scan.getOutput().get(1)), scan);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        // DUP_KEYS row lsn is the identity key, exactly like a UNIQUE table's key columns.
        // The sink renames it into a hidden key column (__DORIS_IVM_KEY_1_ROW_LSN_COL__).
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertEquals(
                ImmutableList.of(Column.IVM_KEY_COL_PREFIX + "1_ROW_LSN_COL__"), keyNames);
    }

    @Test
    void testGroupedAggIdentityKeysAreGroupKeysWithUseFullKeys() {
        LogicalAggregate<Plan> agg = buildGroupedAgg();
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(
                ImmutableList.of(agg.getOutput().get(0), agg.getOutput().get(1)), agg);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        // Aggregate replaces child identity keys with the group-by keys.
        Assertions.assertEquals(ImmutableList.of("id"), keyNames);
    }

    @Test
    void testSinkAliasesDroppedKeyAsHiddenWithUseFullKeys() {
        OlapTable mowTable = PlanConstructor.newOlapTable(31, "mow_uk2", 0, KeysType.UNIQUE_KEYS);
        TableProperty tableProperty = new TableProperty(new java.util.HashMap<>());
        tableProperty.setEnableUniqueKeyMergeOnWrite(true);
        mowTable.setTableProperty(tableProperty);
        enableChangelog(mowTable);
        LogicalOlapScan mowScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), mowTable, ImmutableList.of("db"));
        Slot idSlot = mowScan.getOutput().get(0);
        // Project drops the "name" identity key column.
        LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(idSlot), mowScan);
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(ImmutableList.of(idSlot), project);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertEquals(ImmutableList.of("id", "__DORIS_IVM_KEY_1_name_COL__"), keyNames);
        List<String> outputNames = result.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(outputNames.contains("__DORIS_IVM_KEY_1_name_COL__"));
    }

    @Test
    void testJoinIdentityKeysConcatenateLeftAndRight() {
        OlapTable leftTable = PlanConstructor.newOlapTable(32, "mow_l", 0, KeysType.UNIQUE_KEYS);
        TableProperty leftProperty = new TableProperty(new java.util.HashMap<>());
        leftProperty.setEnableUniqueKeyMergeOnWrite(true);
        leftTable.setTableProperty(leftProperty);
        enableChangelog(leftTable);
        LogicalOlapScan leftScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), leftTable, ImmutableList.of("db"));
        OlapTable rightTable = PlanConstructor.newOlapTable(33, "mow_r", 1, KeysType.UNIQUE_KEYS);
        TableProperty rightProperty = new TableProperty(new java.util.HashMap<>());
        rightProperty.setEnableUniqueKeyMergeOnWrite(true);
        rightTable.setTableProperty(rightProperty);
        enableChangelog(rightTable);
        LogicalOlapScan rightScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), rightTable, ImmutableList.of("db"));
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(leftScan.getOutput().get(0), rightScan.getOutput().get(1))),
                ImmutableList.of(), leftScan, rightScan, JoinReorderContext.EMPTY);
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(
                ImmutableList.of(join.getOutput().get(0), join.getOutput().get(1)), join);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        // Left keys (id, name) are the projected outputs; the same-named right keys are not
        // projected, so each must be materialized under its own hidden key column instead of
        // being folded onto the same-named left outputs (which would silently drop the right
        // dimensions from the full-keys layout).
        String rightIdKey = Column.IVM_KEY_COL_PREFIX + "1_id_COL__";
        String rightNameKey = Column.IVM_KEY_COL_PREFIX + "2_name_COL__";
        Assertions.assertEquals(ImmutableList.of("id", "name", rightIdKey, rightNameKey), keyNames);
        List<String> outputNames = result.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(outputNames.contains(rightIdKey));
        Assertions.assertTrue(outputNames.contains(rightNameKey));
    }

    @Test
    void testUnionIdentityKeysAreArmIndexAndPositionalKeys() {
        OlapTable leftTable = PlanConstructor.newOlapTable(34, "union_l", 0, KeysType.UNIQUE_KEYS);
        TableProperty leftProperty = new TableProperty(new java.util.HashMap<>());
        leftProperty.setEnableUniqueKeyMergeOnWrite(true);
        leftTable.setTableProperty(leftProperty);
        enableChangelog(leftTable);
        LogicalOlapScan leftScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), leftTable, ImmutableList.of("db"));
        OlapTable rightTable = PlanConstructor.newOlapTable(35, "union_r", 0, KeysType.UNIQUE_KEYS);
        TableProperty rightProperty = new TableProperty(new java.util.HashMap<>());
        rightProperty.setEnableUniqueKeyMergeOnWrite(true);
        rightTable.setTableProperty(rightProperty);
        enableChangelog(rightTable);
        LogicalOlapScan rightScan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), rightTable, ImmutableList.of("db"));
        LogicalUnion union = new LogicalUnion(Qualifier.ALL,
                ImmutableList.of(leftScan.getOutput().get(0), leftScan.getOutput().get(1)),
                ImmutableList.of(
                        ImmutableList.of((SlotReference) leftScan.getOutput().get(0),
                                (SlotReference) leftScan.getOutput().get(1)),
                        ImmutableList.of((SlotReference) rightScan.getOutput().get(0),
                                (SlotReference) rightScan.getOutput().get(1))),
                ImmutableList.of(), false, ImmutableList.of(leftScan, rightScan));
        LogicalResultSink<Plan> sink = new LogicalResultSink<>(
                ImmutableList.of(union.getOutput().get(0), union.getOutput().get(1)), union);

        JobContext jobContext = newJobContextWithFullKeys(sink);
        new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().orElseThrow();
        List<String> keyNames = rewriteResult.getIdentityKeySlots().stream()
                .map(Slot::getName).collect(Collectors.toList());
        // Both arms expose 2 identity keys, so the union has arm_index + 2 positional keys.
        Assertions.assertEquals(ImmutableList.of("__DORIS_IVM_UNION_ARM_INDEX_0_COL__",
                "__DORIS_IVM_UNION_KEY_0_0_COL__", "__DORIS_IVM_UNION_KEY_0_1_COL__"), keyNames);
    }

    private JobContext newJobContextWithFullKeys(Plan root) {
        IvmRewriteContext rewriteContext = IvmRewriteContext.create("test_mtmv");
        rewriteContext.setUseFullKeys(true);
        return newJobContextForRoot(root, true, Collections.emptySet(), Optional.of(rewriteContext));
    }

    // Builds a UNIQUE_KEYS MOW table whose schema contains the IVM row-id key column,
    // simulating an already-created IVM materialized view.
    private OlapTable newIvmMvOlapTable(long tableId, String tableName, List<Column> columns) {
        Database database = new Database(1L, "test");
        HashDistributionInfo distributionInfo = new HashDistributionInfo(3, ImmutableList.of(columns.get(0)));
        OlapTable table = new OlapTable(tableId, tableName, columns, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), distributionInfo) {
            @Override
            public Database getDatabase() {
                return database;
            }
        };
        table.setIndexMeta(-1, tableName, table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        table.setQualifiedDbName("test");
        TableProperty tableProperty = new TableProperty(new java.util.HashMap<>());
        tableProperty.setEnableUniqueKeyMergeOnWrite(true);
        table.setTableProperty(tableProperty);
        enableChangelog(table);
        return table;
    }

    private void assertIvmException(IvmFailureReason failureReason, Executable executable) {
        IvmException exception = Assertions.assertThrows(IvmException.class, executable);
        Assertions.assertEquals(failureReason, exception.getFailureReason());
    }

    private JobContext newJobContextForScan(LogicalOlapScan rootScan, boolean enableIvmNormalRewrite) {
        return newJobContextForRoot(rootScan, enableIvmNormalRewrite);
    }

    private JobContext newJobContextForRoot(Plan root, boolean enableIvmNormalRewrite) {
        return newJobContextForRoot(root, enableIvmNormalRewrite, Collections.emptySet(), Optional.empty());
    }

    private JobContext newJobContextForRoot(Plan root, boolean enableIvmNormalRewrite,
            Set<TableNameInfo> excludedTriggerTables) {
        return newJobContextForRoot(root, enableIvmNormalRewrite, excludedTriggerTables, Optional.empty());
    }

    private JobContext newJobContextForRoot(Plan root, boolean enableIvmNormalRewrite,
            Set<TableNameInfo> excludedTriggerTables, Optional<IvmRewriteContext> ivmRewriteContext) {
        ConnectContext connectContext = MemoTestUtils.createConnectContext();
        StatementContext statementContext = new StatementContext(connectContext, null);
        statementContext.setExcludedTriggerTables(excludedTriggerTables);
        Optional<IvmRewriteContext> effectiveIvmRewriteContext = ivmRewriteContext.isPresent()
                ? ivmRewriteContext
                : enableIvmNormalRewrite ? Optional.of(IvmRewriteContext.create("test_mtmv")) : Optional.empty();
        statementContext.setIvmRewriteContext(effectiveIvmRewriteContext);
        CascadesContext cascadesContext = CascadesContext.initContext(statementContext, root, PhysicalProperties.ANY);
        return new JobContext(cascadesContext, PhysicalProperties.ANY);
    }

    private OlapTable newOlapTableWithBoundDb(long tableId, String tableName, KeysType keysType, String dbName) {
        Database database = new Database(1L, dbName);
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("name", Type.STRING, true, AggregateType.NONE, "", ""));
        HashDistributionInfo distributionInfo = new HashDistributionInfo(3, ImmutableList.of(columns.get(0)));
        OlapTable table = new OlapTable(tableId, tableName, columns, keysType,
                new PartitionInfo(), distributionInfo) {
            @Override
            public Database getDatabase() {
                return database;
            }
        };
        table.setIndexMeta(-1, tableName, table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, keysType);
        table.setQualifiedDbName(dbName);
        enableChangelog(table);
        return table;
    }

    private OlapTable newDupTableWithoutChangelogWithBoundDb(long tableId, String tableName, String dbName) {
        Database database = new Database(1L, dbName);
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("name", Type.STRING, true, AggregateType.NONE, "", ""));
        HashDistributionInfo distributionInfo = new HashDistributionInfo(3, ImmutableList.of(columns.get(0)));
        OlapTable table = new OlapTable(tableId, tableName, columns, KeysType.DUP_KEYS,
                new PartitionInfo(), distributionInfo) {
            @Override
            public Database getDatabase() {
                return database;
            }
        };
        table.setIndexMeta(-1, tableName, table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.setQualifiedDbName(dbName);
        return table;
    }

    private OlapTable newAggKeyOlapTableWithBoundDb(long tableId, String tableName, String dbName) {
        Database database = new Database(1L, dbName);
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("value_sum", Type.INT, false, AggregateType.SUM, "0", ""));
        HashDistributionInfo distributionInfo = new HashDistributionInfo(3, ImmutableList.of(columns.get(0)));
        OlapTable table = new OlapTable(tableId, tableName, columns, KeysType.AGG_KEYS,
                new PartitionInfo(), distributionInfo) {
            @Override
            public Database getDatabase() {
                return database;
            }
        };
        table.setIndexMeta(-1, tableName, table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.AGG_KEYS);
        table.setQualifiedDbName(dbName);
        return table;
    }

    private void enableChangelog(OlapTable table) {
        table.setChangelogConfig(new ChangelogConfig(true, ChangelogConfig.TTL_SECONDS, false));
        if (table.getKeysType() == KeysType.DUP_KEYS) {
            addRowLsnColumn(table);
        }
    }

    private void addRowLsnColumn(OlapTable table) {
        MaterializedIndexMeta baseMeta = table.getIndexMetaByIndexId(table.getBaseIndexId());
        List<Column> schema = new ArrayList<>(baseMeta.getSchema());
        schema.add(new Column(Column.ROW_LSN_COL, Type.BIGINT, false, AggregateType.NONE, false,
                "doris row lsn hidden column", false));
        table.setIndexMeta(baseMeta.getIndexId(), table.getName(), schema,
                baseMeta.getSchemaVersion(), baseMeta.getSchemaHash(),
                baseMeta.getShortKeyColumnCount(), baseMeta.getStorageType(), baseMeta.getKeysType());
        table.rebuildFullSchema();
    }

    @Test
    void testRewriteIvmHiddenOutputCoercesRowIdPlaceholderToTargetType() {
        Alias placeholder = new Alias(new NullLiteral(LargeIntType.INSTANCE), Column.IVM_ROW_ID_COL);
        ExprId placeholderExprId = placeholder.getExprId();
        Slot slot = scan.getOutput().get(0);
        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(placeholder, slot), scan);

        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(project, newJobContext(true));

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> rewrittenProject = (LogicalProject<?>) result;
        Alias rewrittenRowId = (Alias) rewrittenProject.getProjects().get(0);
        Assertions.assertEquals(placeholderExprId, rewrittenRowId.getExprId());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, rewrittenRowId.getName());
        Assertions.assertInstanceOf(Cast.class, rewrittenRowId.child());
        Cast cast = (Cast) rewrittenRowId.child();
        Assertions.assertEquals(LargeIntType.INSTANCE, cast.getDataType());
        Assertions.assertInstanceOf(Slot.class, cast.child());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, ((Slot) cast.child()).getName());
    }

    @Test
    void testCompleteRebuildCoercesHiddenArrayAggCarrierAndMatchesThroughCast() {
        Database database = new Database(99L, "test_db");
        List<Column> columns = ImmutableList.of(
                new Column("k1", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("d1", Type.DATE, false, AggregateType.NONE, null, ""));
        OlapTable table = new OlapTable(9901L, "t_legacy_date", columns, KeysType.DUP_KEYS,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(columns.get(0)))) {
            @Override
            public Database getDatabase() {
                return database;
            }
        };
        table.setIndexMeta(-1, "t_legacy_date", table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.setQualifiedDbName("test_db");
        enableChangelog(table);
        LogicalOlapScan dateScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
        Slot k1 = dateScan.getOutput().get(0);
        Slot d1 = dateScan.getOutput().get(1);

        Alias collectAlias = new Alias(new CollectList(d1), "arr");
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(k1),
                ImmutableList.of(k1, collectAlias),
                true, Optional.empty(), dateScan);
        Alias szAlias = new Alias(new Cardinality(collectAlias.toSlot()), "sz");
        LogicalProject<LogicalAggregate<LogicalOlapScan>> userProject = new LogicalProject<>(
                ImmutableList.of(k1, szAlias), agg);

        String hiddenCarrierName = IvmUtil.ivmAggHiddenColumnName(0, IvmAggFunctionKind.COLLECT_LIST.name());
        ArrayType storedCarrierType = ArrayType.of(DateV2Type.INSTANCE);
        Alias hiddenCarrierPlaceholder = new Alias(new NullLiteral(storedCarrierType), hiddenCarrierName);
        Alias rowIdPlaceholder = new Alias(new NullLiteral(BigIntType.INSTANCE), Column.IVM_ROW_ID_COL);
        LogicalProject<Plan> sinkProject = new LogicalProject<>(
                ImmutableList.of(k1, szAlias.toSlot(), hiddenCarrierPlaceholder, rowIdPlaceholder), userProject);

        MTMV mv = Mockito.mock(MTMV.class);
        Mockito.when(mv.getColumn(hiddenCarrierName)).thenReturn(new Column(
                hiddenCarrierName, storedCarrierType.toCatalogDataType(), false, AggregateType.NONE, true, null, ""));
        JobContext jobContext = newJobContextForRoot(sinkProject, true, Collections.emptySet(),
                Optional.of(IvmRewriteContext.complete(mv)));
        Plan result = new IvmNormalizeUniqKeysMTMV().normalize(sinkProject, jobContext);

        Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> rewrittenSinkProject = (LogicalProject<?>) result;
        List<NamedExpression> carrierOutputs = rewrittenSinkProject.getProjects().stream()
                .filter(e -> hiddenCarrierName.equalsIgnoreCase(e.getName()))
                .collect(Collectors.toList());
        Assertions.assertEquals(1, carrierOutputs.size(),
                "cast-wrapped hidden carrier must be reused without duplicating carrier column");
        Alias carrierAlias = (Alias) carrierOutputs.get(0);
        Assertions.assertInstanceOf(Cast.class, carrierAlias.child());
        Assertions.assertEquals(storedCarrierType, carrierAlias.child().getDataType());
    }

    @Test
    void testAggregateSkipsChildRowIdForScanOneRowJoinAndUnion() {
        // 1. Scan with hidden IVM/storage columns (__DORIS_IVM_ROW_ID_COL__ and __DORIS_SEQUENCE_COL__)
        //    under Aggregate: masks hidden columns, emits no child row_id, and records only agg row_id.
        OlapTable cascadingMv = newIvmMvOlapTable(8101L, "t_agg_cascading_mv", ImmutableList.of(
                new Column(Column.IVM_ROW_ID_COL, Type.LARGEINT, true, AggregateType.NONE, false, null, ""),
                new Column("id", Type.INT, true, AggregateType.NONE, false, "0", ""),
                new Column("name", Type.STRING, false, AggregateType.NONE, true, "", ""),
                new Column(Column.SEQUENCE_COL, Type.BIGINT, false, AggregateType.NONE, false, "0", "")));
        LogicalOlapScan cascadingScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), cascadingMv,
                ImmutableList.of("test"));
        Slot cascadingId = cascadingScan.getOutput().get(1);
        LogicalAggregate<Plan> scanAgg = new LogicalAggregate<>(
                ImmutableList.of(cascadingId),
                ImmutableList.of(cascadingId, new Alias(new Count(), "cnt")),
                true, Optional.empty(), cascadingScan);
        JobContext scanJob = newJobContextForRoot(scanAgg, true);
        LogicalProject<?> scanAggTop = (LogicalProject<?>) new IvmNormalizeUniqKeysMTMV().normalize(scanAgg, scanJob);
        LogicalAggregate<?> normalizedScanAgg = (LogicalAggregate<?>) scanAggTop.child();
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, scanAggTop.getOutput().get(0).getName());
        Assertions.assertTrue(normalizedScanAgg.child().getOutput().stream()
                .noneMatch(s -> Column.IVM_ROW_ID_COL.equals(s.getName())
                        || Column.SEQUENCE_COL.equals(s.getName())),
                "aggregate child scan must mask IVM and storage hidden columns and omit child row_id");
        Assertions.assertEquals(1,
                scanJob.getCascadesContext().getIvmRewriteResult().orElseThrow().getRowIdDeterminism().size());

        // 2. Scan without hidden columns under Aggregate: returned directly without a wrapper Project.
        OlapTable mowTable = newOlapTableWithBoundDb(8102L, "t_agg_mow", KeysType.UNIQUE_KEYS, "test");
        mowTable.setEnableUniqueKeyMergeOnWrite(true);
        LogicalOlapScan mowScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), mowTable,
                ImmutableList.of("test"));
        Slot mowId = mowScan.getOutput().get(0);
        LogicalAggregate<Plan> mowAgg = new LogicalAggregate<>(
                ImmutableList.of(mowId),
                ImmutableList.of(mowId, new Alias(new Count(), "cnt")),
                true, Optional.empty(), mowScan);
        LogicalProject<?> mowAggTop = (LogicalProject<?>) new IvmNormalizeUniqKeysMTMV()
                .normalize(mowAgg, newJobContextForRoot(mowAgg, true));
        Assertions.assertSame(mowScan, ((LogicalAggregate<?>) mowAggTop.child()).child(),
                "scan without hidden columns under aggregate should not wrap an extra Project");

        // 3. OneRowRelation under Aggregate: no constant row_id prepended.
        Alias oneAlias = new Alias(new IntegerLiteral(1), "k");
        LogicalOneRowRelation oneRow = new LogicalOneRowRelation(
                PlanConstructor.getNextRelationId(), ImmutableList.of(oneAlias));
        LogicalAggregate<Plan> oneRowAgg = new LogicalAggregate<>(
                ImmutableList.of(oneAlias.toSlot()),
                ImmutableList.of(oneAlias.toSlot(), new Alias(new Count(), "cnt")),
                true, Optional.empty(), oneRow);
        LogicalProject<?> oneRowAggTop = (LogicalProject<?>) new IvmNormalizeUniqKeysMTMV()
                .normalize(oneRowAgg, newJobContextForRoot(oneRowAgg, true));
        Assertions.assertSame(oneRow, ((LogicalAggregate<?>) oneRowAggTop.child()).child());

        // 4. LEFT OUTER JOIN under Aggregate: no match-flag projects, no child row_ids, no compose project.
        OlapTable leftTable = newOlapTableWithBoundDb(8103L, "t_agg_l", KeysType.UNIQUE_KEYS, "test");
        leftTable.setEnableUniqueKeyMergeOnWrite(true);
        OlapTable rightTable = newOlapTableWithBoundDb(8104L, "t_agg_r", KeysType.UNIQUE_KEYS, "test");
        rightTable.setEnableUniqueKeyMergeOnWrite(true);
        LogicalOlapScan leftScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), leftTable,
                ImmutableList.of("test"));
        LogicalOlapScan rightScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), rightTable,
                ImmutableList.of("test"));
        LogicalJoin<Plan, Plan> outerJoin = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(leftScan.getOutput().get(0), rightScan.getOutput().get(0))),
                leftScan, rightScan, JoinReorderContext.EMPTY);
        LogicalAggregate<Plan> joinAgg = new LogicalAggregate<>(
                ImmutableList.of(leftScan.getOutput().get(0)),
                ImmutableList.of(leftScan.getOutput().get(0), new Alias(new Count(), "cnt")),
                true, Optional.empty(), outerJoin);
        JobContext joinJob = newJobContextForRoot(joinAgg, true);
        LogicalProject<?> joinAggTop = (LogicalProject<?>) new IvmNormalizeUniqKeysMTMV().normalize(joinAgg, joinJob);
        LogicalAggregate<?> normalizedJoinAgg = (LogicalAggregate<?>) joinAggTop.child();
        Assertions.assertInstanceOf(LogicalJoin.class, normalizedJoinAgg.child(),
                "outer join under aggregate must not add a row_id compose Project");
        LogicalJoin<?, ?> normalizedJoin = (LogicalJoin<?, ?>) normalizedJoinAgg.child();
        Assertions.assertSame(leftScan, normalizedJoin.left());
        Assertions.assertSame(rightScan, normalizedJoin.right());
        Assertions.assertTrue(normalizedJoin.collectToList(Plan.class::isInstance).stream()
                .flatMap(node -> ((Plan) node).getOutput().stream())
                .noneMatch(s -> IvmUtil.isIvmHiddenColumn(s.getName())),
                "no IVM hidden columns (row_id or outer-join match flags) should exist under aggregate");
        Assertions.assertEquals(1,
                joinJob.getCascadesContext().getIvmRewriteResult().orElseThrow().getRowIdDeterminism().size());

        // 5. UNION ALL under Aggregate: no per-arm row_id hash projects and no union row_id output.
        LogicalOlapScan arm1 = new LogicalOlapScan(PlanConstructor.getNextRelationId(), leftTable,
                ImmutableList.of("test"));
        LogicalOlapScan arm2 = new LogicalOlapScan(PlanConstructor.getNextRelationId(), rightTable,
                ImmutableList.of("test"));
        SlotReference unionId = new SlotReference("id", IntegerType.INSTANCE, false);
        LogicalUnion union = new LogicalUnion(Qualifier.ALL,
                ImmutableList.of(unionId),
                ImmutableList.of(
                        ImmutableList.of((SlotReference) arm1.getOutput().get(0)),
                        ImmutableList.of((SlotReference) arm2.getOutput().get(0))),
                ImmutableList.of(), false, ImmutableList.of(arm1, arm2));
        LogicalAggregate<Plan> unionAgg = new LogicalAggregate<>(
                ImmutableList.of(unionId),
                ImmutableList.of(unionId, new Alias(new Count(), "cnt")),
                true, Optional.empty(), union);
        JobContext unionJob = newJobContextForRoot(unionAgg, true);
        LogicalProject<?> unionAggTop = (LogicalProject<?>) new IvmNormalizeUniqKeysMTMV()
                .normalize(unionAgg, unionJob);
        LogicalAggregate<?> normalizedUnionAgg = (LogicalAggregate<?>) unionAggTop.child();
        Assertions.assertSame(union, normalizedUnionAgg.child(),
                "union under aggregate must not wrap arms with row_id hash Projects");
        Assertions.assertEquals(1,
                unionJob.getCascadesContext().getIvmRewriteResult().orElseThrow().getRowIdDeterminism().size());
    }

    @Test
    void testAggregateStillValidatesBaseScanKeysTypeAndChangelog() {
        // Non-excluded AGG_KEYS table under aggregate must still be rejected.
        OlapTable aggKeyTable = newAggKeyOlapTableWithBoundDb(8111L, "t_agg_key_bad", "test");
        enableChangelog(aggKeyTable);
        LogicalOlapScan aggKeyScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), aggKeyTable,
                ImmutableList.of("test"));
        LogicalAggregate<Plan> aggOverAggKey = new LogicalAggregate<>(
                ImmutableList.of(aggKeyScan.getOutput().get(0)),
                ImmutableList.of(aggKeyScan.getOutput().get(0), new Alias(new Count(), "cnt")),
                true, Optional.empty(), aggKeyScan);
        assertIvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(aggOverAggKey,
                        newJobContextForRoot(aggOverAggKey, true)));

        // Non-excluded UNIQUE_KEYS table without MOW under aggregate must still be rejected.
        OlapTable morTable = newOlapTableWithBoundDb(8112L, "t_mor_bad", KeysType.UNIQUE_KEYS, "test");
        LogicalOlapScan morScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), morTable,
                ImmutableList.of("test"));
        LogicalAggregate<Plan> aggOverMor = new LogicalAggregate<>(
                ImmutableList.of(morScan.getOutput().get(0)),
                ImmutableList.of(morScan.getOutput().get(0), new Alias(new Count(), "cnt")),
                true, Optional.empty(), morScan);
        assertIvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(aggOverMor, newJobContextForRoot(aggOverMor, true)));

        // Non-excluded DUP_KEYS table without changelog under aggregate must still be rejected.
        OlapTable dupNoChangelog = newDupTableWithoutChangelogWithBoundDb(8113L, "t_dup_no_cl", "test");
        LogicalOlapScan dupScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), dupNoChangelog,
                ImmutableList.of("test"));
        LogicalAggregate<Plan> aggOverDupNoCl = new LogicalAggregate<>(
                ImmutableList.of(dupScan.getOutput().get(0)),
                ImmutableList.of(dupScan.getOutput().get(0), new Alias(new Count(), "cnt")),
                true, Optional.empty(), dupScan);
        assertIvmException(IvmFailureReason.CHANGELOG_NOT_ENABLED,
                () -> new IvmNormalizeUniqKeysMTMV().normalize(aggOverDupNoCl,
                        newJobContextForRoot(aggOverDupNoCl, true)));
    }

    @Test
    void testAggregateWithExcludedDupWithoutChangelogOmitsUuidNumeric() {
        OlapTable excludedDup = newDupTableWithoutChangelogWithBoundDb(8114L, "t_excluded_dup", "test");
        LogicalOlapScan dupScan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), excludedDup,
                ImmutableList.of("test"));
        Slot id = dupScan.getOutput().get(0);
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(id),
                ImmutableList.of(id, new Alias(new Count(), "cnt")),
                true, Optional.empty(), dupScan);
        JobContext jobContext = newJobContextForRoot(agg, true,
                Collections.singleton(new TableNameInfo("internal", "test", "t_excluded_dup")));
        LogicalProject<?> top = (LogicalProject<?>) new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);
        LogicalAggregate<?> normalizedAgg = (LogicalAggregate<?>) top.child();
        Assertions.assertSame(dupScan, normalizedAgg.child());
        Assertions.assertFalse(normalizedAgg.child().anyMatch(
                node -> ((Plan) node).getExpressions().stream().anyMatch(UuidNumeric.class::isInstance)),
                "excluded DUP scan under aggregate must not inject nondeterministic uuid_numeric()");
    }
}
