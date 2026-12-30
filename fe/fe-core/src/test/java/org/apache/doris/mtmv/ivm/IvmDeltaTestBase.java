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
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.OlapTableFactory;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate.PartitionUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.common.FeConstants;
import org.apache.doris.mtmv.MTMVJobInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVRefreshInfo;
import org.apache.doris.mtmv.MTMVRefreshSnapshot;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVStatus;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.BindRelation;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PreAggStatus;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

abstract class IvmDeltaTestBase {

    static {
        FeConstants.runningUnitTest = true;
    }

    @AfterEach
    void clearConnectContext() {
        ConnectContext.remove();
    }

    protected LogicalOlapScan buildScan() {
        OlapTable table = PlanConstructor.newOlapTable(0, "t1", 0);
        addTestPartition(table);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        registerTestStreams(table);
        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
        return scan;
    }

    /** Builds an incremental delta scan (LogicalOlapTableStreamScan with isIncremental=true). */
    protected LogicalOlapTableStreamScan buildDeltaScan() {
        OlapTable table = PlanConstructor.newOlapTable(0, "t1", 0);
        addTestPartition(table);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        return new LogicalOlapTableStreamScan(PlanConstructor.getNextRelationId(), buildStreamWrapper(table),
                ImmutableList.of("test_db"), ImmutableList.of(), ImmutableList.of(),
                Optional.empty(), ImmutableList.of());
    }

    /** Builds an incremental delta scan for the given table id and name. */
    protected LogicalOlapTableStreamScan buildDeltaScanForTable(long tableId, String tableName) {
        OlapTable table = PlanConstructor.newOlapTable(tableId, tableName, 0);
        addTestPartition(table);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        return new LogicalOlapTableStreamScan(PlanConstructor.getNextRelationId(), buildStreamWrapper(table),
                ImmutableList.of("test_db"), ImmutableList.of(), ImmutableList.of(),
                Optional.empty(), ImmutableList.of());
    }

    /** Builds a scan for the given table id and name (for delta plan generator tests). */
    protected LogicalOlapScan buildScanForTable(long tableId, String tableName) {
        return buildScanForTable(tableId, tableName, KeysType.DUP_KEYS);
    }

    protected LogicalOlapScan buildScanForTable(long tableId, String tableName, KeysType keysType) {
        OlapTable table = PlanConstructor.newOlapTable(tableId, tableName, 0, keysType);
        addTestPartition(table);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        registerTestStreams(table);
        return new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
    }

    /** Builds a scan whose second column is a non-key NOT NULL VARCHAR(20) column widened by stream scans. */
    protected LogicalOlapScan buildScanWithNonKeyNotNullColumn(long tableId, String tableName, KeysType keysType) {
        List<Column> schema = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, false, "0", ""),
                new Column("name", ScalarType.createVarcharType(20), false, AggregateType.NONE, false, "", ""));
        OlapTable table = (OlapTable) new OlapTableFactory().init(TableType.OLAP, false)
                .withTableId(tableId)
                .withTableName(tableName)
                .withSchema(schema)
                .withKeysType(keysType)
                .withPartitionInfo(new SinglePartitionInfo())
                .withDistributionInfo(new RandomDistributionInfo(1))
                .build();
        table.setBaseIndexId(tableId);
        table.setIndexMeta(tableId, tableName, schema, 0, 0, (short) 0, TStorageType.COLUMN, keysType);
        table.rebuildFullSchema();
        addTestPartition(table);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        registerTestStreams(table);
        return new LogicalOlapScan(PlanConstructor.getNextRelationId(), table, ImmutableList.of("test_db"));
    }

    /** Builds the regular post-refresh snapshot scan of a delta scan's base table. */
    protected LogicalPlan buildPostSnapshotScan(LogicalOlapTableStreamScan streamScan) {
        OlapTable baseTable = streamScan.getTable().getBaseTable();
        LogicalOlapScan scan = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(),
                baseTable,
                ImmutableList.of("test_db"),
                ImmutableList.of(),
                baseTable.getPartitionIds(),
                baseTable.getBaseIndexId(),
                PreAggStatus.unset(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                ImmutableList.of());
        return BindRelation.checkAndAddDeleteSignFilter(scan, ConnectContext.get(), baseTable);
    }

    private OlapTableStreamWrapper buildStreamWrapper(OlapTable baseTable) {
        OlapTableStream stream = registerTestStream(baseTable, 1L);
        return new OlapTableStreamWrapper(stream, baseTable, ImmutableList.of());
    }

    protected OlapTableStream getRegisteredStream(OlapTable baseTable, long mvId) {
        Database db = Env.getCurrentInternalCatalog().getDbNullable("test_db");
        Assertions.assertNotNull(db, "test_db should exist");
        return (OlapTableStream) db.getTableNullable(IvmUtil.streamName(mvId, baseTable.getFullQualifiers()));
    }

    protected void advanceStreamToBaseTable(OlapTable baseTable, OlapTableStream stream) {
        long currentTso = baseTable.getPartitions().iterator().next().getTso();
        setStreamOffset(baseTable, stream, currentTso);
    }

    protected void bumpBaseTableTso(OlapTable baseTable, long tso) {
        long version = Partition.PARTITION_INIT_VERSION + 1;
        for (Partition partition : baseTable.getPartitions()) {
            partition.setVisibleVersionAndTime(version, tso, tso);
            partition.setNextVersion(version + 1);
            version++;
        }
    }

    protected void setStreamOffset(OlapTable baseTable, OlapTableStream stream, long offset) {
        Map<Long, PartitionUpdate> updates = new HashMap<>();
        for (Partition partition : baseTable.getPartitions()) {
            updates.put(partition.getId(),
                    new PartitionUpdate(null, PartitionStreamState.initial().atOffset(offset)));
        }
        baseTable.writeLock();
        try {
            stream.unprotectedUpdateStreamUpdate(
                    new OlapTableStreamUpdate(updates), System.currentTimeMillis());
        } finally {
            baseTable.writeUnlock();
        }
    }

    protected void registerTestStreams(OlapTable baseTable) {
        registerTestStream(baseTable, 0L);
        registerTestStream(baseTable, 1L);
    }

    protected OlapTableStream registerTestStream(OlapTable baseTable, long mvId) {
        Database db = Env.getCurrentInternalCatalog().getDbNullable("test_db");
        if (db == null) {
            db = new Database(10_000L, "test_db");
            Env.getCurrentEnv().unprotectCreateDb(db);
        }
        // Register the base table so the stream can resolve it by id (see TableStreamBaseTableInfo).
        // Mock table ids and names are both reused across tests, sometimes with a different id for
        // the same name; Database.registerTable refuses same-name registration, so drop any stale
        // object registered under the id or under the name before registering.
        TableIf registered = db.getTableNullable(baseTable.getId());
        if (registered != null && registered != baseTable) {
            db.unregisterTable(baseTable.getId());
        }
        TableIf sameName = db.getTableNullable(baseTable.getName());
        if (sameName != null && sameName != baseTable) {
            db.unregisterTable(sameName.getId());
        }
        db.registerTable(baseTable);
        String streamName = IvmUtil.streamName(mvId, baseTable.getFullQualifiers());
        db.unregisterTable(streamName);
        OlapTableStream stream = new OlapTableStream(baseTable.getId() * 10L + 10_000L + mvId,
                streamName, baseTable);
        db.registerTable(stream);
        Env.getCurrentEnv().getTableStreamManager().addTableStream(stream);
        return stream;
    }

    /**
     * Builds a scan over a DUP_KEYS table that contains an additional {@code binlog_op}
     * column (TinyInt). Schema: id (INT key), name (STRING key), binlog_op (TINYINT).
     */
    // buildScanWithOpColumn removed — mock binlog_op column (IVM_MOCK_BINLOG_OPERATION_COL)
    // is no longer used; delta scans use real __DORIS_CHANGELOG_OP__ via the stream path.

    protected LogicalResultSink<LogicalProject<LogicalOlapScan>> buildScanPlan(LogicalOlapScan scan) {
        // Mimic `SELECT *`: only visible columns reach the plan, hidden columns such as
        // __DORIS_ROW_LSN_COL__ stay out of the MV definition (they only feed the row-id).
        ImmutableList<NamedExpression> exprs = visibleOutputs(scan);
        LogicalProject<LogicalOlapScan> project = new LogicalProject<>(exprs, scan);
        return new LogicalResultSink<>(exprs, project);
    }

    protected LogicalResultSink<LogicalProject<LogicalProject<LogicalOlapScan>>> buildProjectScanPlan(LogicalOlapScan scan) {
        // Same `SELECT *` semantics as buildScanPlan: only visible columns reach the plan.
        ImmutableList<NamedExpression> exprs = visibleOutputs(scan);
        LogicalProject<LogicalOlapScan> innerProject = new LogicalProject<>(exprs, scan);
        LogicalProject<LogicalProject<LogicalOlapScan>> outerProject = new LogicalProject<>(exprs, innerProject);
        return new LogicalResultSink<>(exprs, outerProject);
    }

    private ImmutableList<NamedExpression> visibleOutputs(LogicalOlapScan scan) {
        return scan.getOutput().stream()
                .filter(slot -> slot instanceof SlotReference && ((SlotReference) slot).isVisible())
                .map(NamedExpression.class::cast)
                .collect(ImmutableList.toImmutableList());
    }

    protected LogicalResultSink<LogicalProject<LogicalFilter<LogicalOlapScan>>> buildFilterScanPlan(
            LogicalOlapScan scan, Expression predicate) {
        LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(ImmutableSet.of(predicate), scan);
        ImmutableList<NamedExpression> exprs = ImmutableList.copyOf(scan.getOutput());
        LogicalProject<LogicalFilter<LogicalOlapScan>> project = new LogicalProject<>(exprs, filter);
        return new LogicalResultSink<>(exprs, project);
    }

    protected ConnectContext newConnectContext() {
        ConnectContext connectContext = MemoTestUtils.createConnectContext();
        StatementContext statementContext = new StatementContext(connectContext, null);
        statementContext.setIvmRewriteContext(Optional.of(IvmRewriteContext.create("test_mtmv")));
        connectContext.setStatementContext(statementContext);
        return connectContext;
    }

    protected ConnectContext ensureStatementContext(ConnectContext connectContext) {
        if (connectContext.getStatementContext() != null) {
            return connectContext;
        }
        StatementContext statementContext = new StatementContext(connectContext, null);
        statementContext.setIvmRewriteContext(Optional.of(IvmRewriteContext.create("test_mtmv")));
        connectContext.setStatementContext(statementContext);
        return connectContext;
    }

    protected JobContext newJobContextForRoot(Plan root, ConnectContext connectContext) {
        CascadesContext cascadesContext = CascadesContext.initContext(
                connectContext.getStatementContext(), root, PhysicalProperties.ANY);
        return new JobContext(cascadesContext, PhysicalProperties.ANY);
    }

    protected PlanBundle normalizeAggPlan(LogicalAggregate<? extends Plan> agg) {
        return normalizeAggPlan(agg, newConnectContext());
    }

    protected PlanBundle normalizeAggPlan(LogicalAggregate<? extends Plan> agg, ConnectContext connectContext) {
        JobContext jobContext = newJobContextForRoot(agg, connectContext);
        Plan normalizedPlan = new IvmNormalizeUniqKeysMTMV().normalize(agg, jobContext);
        IvmRewriteResult rewriteResult = publishNormalizeResult(jobContext, normalizedPlan);
        return new PlanBundle(connectContext, normalizedPlan, rewriteResult);
    }

    /**
     * Publishes a normalized plan the way {@code IvmNormalizeMTMV} does, which is what a statement's
     * normalize rule does around the normalizer: the normalizer builds the plan, its caller records it
     * on the statement's rewrite result. Tests that read the recorded plan publish it the same way.
     */
    protected static IvmRewriteResult publishNormalizeResult(JobContext jobContext, Plan normalizedPlan) {
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getOrCreateIvmRewriteResult();
        rewriteResult.setNormalizeRewritten(true);
        rewriteResult.setNormalizedPlan(normalizedPlan);
        return rewriteResult;
    }

    protected MTMV buildMtmvFromPlan(List<Slot> output) {
        return buildMtmv(output, KeysType.UNIQUE_KEYS, true, false);
    }

    /**
     * Builds an append-only detail MV over the same output: a plain DUP table, with no merge-on-write
     * property, no sequence column and no delete sign, which is the table model of that MV.
     */
    protected MTMV buildDupMtmvFromPlan(List<Slot> output) {
        return buildMtmv(output, KeysType.DUP_KEYS, false, true);
    }

    private MTMV buildMtmv(List<Slot> output, KeysType keysType, boolean mergeOnWrite, boolean enableIvm) {
        List<Column> schema = output.stream().map(this::toColumn).collect(Collectors.toList());
        if (mergeOnWrite) {
            // Only the unique-key model maintains a row through a delete sign and a sequence column.
            schema.add(new Column(Column.DELETE_SIGN, ScalarType.createType(PrimitiveType.BIGINT), false,
                    AggregateType.NONE, false, "", false, -1));
            schema.add(new Column(Column.SEQUENCE_COL, ScalarType.createType(PrimitiveType.BIGINT), false,
                    AggregateType.NONE, false, "", false, -1));
        }

        MTMV mtmv = (MTMV) new OlapTableFactory().init(TableType.MATERIALIZED_VIEW, false)
                .withTableId(1L)
                .withTableName("test_mv")
                .withSchema(schema)
                .withKeysType(keysType)
                .withPartitionInfo(new SinglePartitionInfo())
                .withDistributionInfo(new RandomDistributionInfo(1))
                .withQuerySql("select 1")
                .withMvProperties(new HashMap<>())
                .build();
        mtmv.setQualifiedDbName("test_db");
        mtmv.setState(OlapTableState.NORMAL);
        mtmv.setBaseIndexId(1L);
        mtmv.setIndexMeta(1L, "test_mv", schema, 0, 0, (short) 0, TStorageType.COLUMN, keysType);
        mtmv.rebuildFullSchema();
        mtmv.setRefreshInfo((MTMVRefreshInfo) null);
        mtmv.setStatus(new MTMVStatus());
        mtmv.setJobInfo(new MTMVJobInfo("job1"));
        mtmv.setMvProperties(new HashMap<>());
        mtmv.setRelation(new MTMVRelation(Sets.newHashSet(), Sets.newHashSet(), Sets.newHashSet(),
                Sets.newHashSet(), Sets.newHashSet()));
        mtmv.setMvPartitionInfo(new MTMVPartitionInfo());
        mtmv.setRefreshSnapshot(new MTMVRefreshSnapshot());
        TableProperty tableProperty = new TableProperty(new HashMap<>());
        if (mergeOnWrite) {
            tableProperty.setEnableUniqueKeyMergeOnWrite(true);
        }
        mtmv.setTableProperty(tableProperty);
        if (enableIvm) {
            mtmv.getIvmInfo().setEnableIvm(true);
        }
        return mtmv;
    }

    protected Column toColumn(Slot slot) {
        Type type = slot.getDataType().toCatalogDataType();
        boolean isVisible = !(Column.IVM_ROW_ID_COL.equals(slot.getName()) || IvmUtil.isIvmHiddenColumn(slot.getName()));
        return new Column(slot.getName(), type, false, AggregateType.NONE, slot.nullable(), "",
                isVisible, Column.COLUMN_UNIQUE_ID_INIT_VALUE);
    }

    protected LogicalAggregate<LogicalOlapScan> buildGroupedAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Alias countAlias = new Alias(new Count(), "cnt");
        Alias sumAlias = new Alias(new Sum(idSlot), "sum_id");
        Alias avgAlias = new Alias(new Avg(idSlot), "avg_id");
        return new LogicalAggregate<>(ImmutableList.of(idSlot),
                ImmutableList.of(idSlot, countAlias, sumAlias, avgAlias),
                true, Optional.empty(), scan);
    }

    protected LogicalAggregate<LogicalOlapScan> buildScalarAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Alias countAlias = new Alias(new Count(), "cnt");
        Alias sumAlias = new Alias(new Sum(idSlot), "sum_id");
        return new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(countAlias, sumAlias),
                true, Optional.empty(), scan);
    }

    protected LogicalAggregate<LogicalOlapScan> buildCountExprAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Alias countAlias = new Alias(new Count(nameSlot), "cnt_name");
        return new LogicalAggregate<>(ImmutableList.of(idSlot), ImmutableList.of(idSlot, countAlias),
                true, Optional.empty(), scan);
    }

    protected LogicalAggregate<LogicalOlapScan> buildMaxAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Alias maxAlias = new Alias(new Max(nameSlot), "mx");
        return new LogicalAggregate<>(ImmutableList.of(idSlot), ImmutableList.of(idSlot, maxAlias),
                true, Optional.empty(), scan);
    }

    protected LogicalAggregate<LogicalOlapScan> buildMinAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Alias minAlias = new Alias(new Min(nameSlot), "mn");
        return new LogicalAggregate<>(ImmutableList.of(idSlot), ImmutableList.of(idSlot, minAlias),
                true, Optional.empty(), scan);
    }

    protected void enableChangelog(OlapTable table) {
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

    /** Scalar MIN — no group-by keys. */
    protected LogicalAggregate<LogicalOlapScan> buildScalarMinAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Alias minAlias = new Alias(new Min(idSlot), "mn");
        return new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(minAlias),
                true, Optional.empty(), scan);
    }

    /** Scalar MAX — no group-by keys. */
    protected LogicalAggregate<LogicalOlapScan> buildScalarMaxAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Alias maxAlias = new Alias(new Max(idSlot), "mx");
        return new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(maxAlias),
                true, Optional.empty(), scan);
    }

    /** Combined MIN + MAX on same column with group-by. */
    protected LogicalAggregate<LogicalOlapScan> buildMinMaxAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Alias minAlias = new Alias(new Min(nameSlot), "mn");
        Alias maxAlias = new Alias(new Max(nameSlot), "mx");
        return new LogicalAggregate<>(ImmutableList.of(idSlot),
                ImmutableList.of(idSlot, minAlias, maxAlias),
                true, Optional.empty(), scan);
    }

    /** GROUP BY k1, k2 (composite keys) with SUM + COUNT. */
    protected LogicalAggregate<LogicalOlapScan> buildCompositeGroupAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Alias countAlias = new Alias(new Count(), "cnt");
        Alias sumAlias = new Alias(new Sum(idSlot), "sum_id");
        return new LogicalAggregate<>(ImmutableList.of(idSlot, nameSlot),
                ImmutableList.of(idSlot, nameSlot, countAlias, sumAlias),
                true, Optional.empty(), scan);
    }

    /** SUM(id + name) — expression (non-Slot) aggregate argument. */
    protected LogicalAggregate<LogicalOlapScan> buildExprAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Expression addExpr = new Add(idSlot, nameSlot);
        Alias sumAlias = new Alias(new Sum(addExpr), "sum_expr");
        Alias cntAlias = new Alias(new Count(), "cnt");
        return new LogicalAggregate<>(ImmutableList.of(idSlot),
                ImmutableList.of(idSlot, sumAlias, cntAlias),
                true, Optional.empty(), scan);
    }

    /** MIN(id + name), MAX(id + name) — expression args for MIN/MAX. */
    protected LogicalAggregate<LogicalOlapScan> buildExprMinMaxAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        Expression addExpr = new Add(idSlot, nameSlot);
        Alias minAlias = new Alias(new Min(addExpr), "mn_expr");
        Alias maxAlias = new Alias(new Max(addExpr), "mx_expr");
        return new LogicalAggregate<>(ImmutableList.of(idSlot),
                ImmutableList.of(idSlot, minAlias, maxAlias),
                true, Optional.empty(), scan);
    }

    protected UnboundTableSink<?> getSink(InsertIntoTableCommand command) {
        Assertions.assertInstanceOf(UnboundTableSink.class, command.getLogicalQuery());
        return (UnboundTableSink<?>) command.getLogicalQuery();
    }

    protected static final class PlanBundle {
        protected final ConnectContext connectContext;
        protected final Plan normalizedPlan;
        protected final IvmRewriteResult rewriteResult;

        protected PlanBundle(ConnectContext connectContext, Plan normalizedPlan, IvmRewriteResult rewriteResult) {
            this.connectContext = connectContext;
            this.normalizedPlan = normalizedPlan;
            this.rewriteResult = rewriteResult;
        }
    }

    private void addTestPartition(OlapTable table) {
        if (!table.getPartitions().isEmpty()) {
            return;
        }
        long partitionId = table.getId() * 100 + 1;
        addTestPartition(table, "p1", partitionId);
    }

    protected void addTestPartition(OlapTable table, String name, long partitionId) {
        Partition partition = new Partition(partitionId, name,
                new MaterializedIndex(table.getBaseIndexId(), MaterializedIndex.IndexState.NORMAL),
                new RandomDistributionInfo(1));
        partition.setVisibleVersionAndTime(Partition.PARTITION_INIT_VERSION + 1,
                partitionId * 10, partitionId * 10);
        partition.setNextVersion(Partition.PARTITION_INIT_VERSION + 2);
        table.addPartition(partition);
    }

    /**
     * Builds a scan for a table with two partitions, p1 and p2, so that a partition subset is
     * available to restrict a scan to.
     */
    protected LogicalOlapScan buildScanForTableWithTwoPartitions(long tableId, String tableName) {
        OlapTable table = PlanConstructor.newOlapTable(tableId, tableName, 0);
        addTestPartition(table);
        addTestPartition(table, "p2", tableId * 100 + 2);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        registerTestStreams(table);
        return new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
    }
}
