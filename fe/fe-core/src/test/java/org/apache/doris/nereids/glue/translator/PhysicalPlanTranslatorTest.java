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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.analysis.ArithmeticExpr;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.GroupingInfo;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.SortInfo;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.processor.post.PlanPostProcessors;
import org.apache.doris.nereids.properties.DataTrait;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.PreAggStatus;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.planner.AggregationNode;
import org.apache.doris.planner.AnalyticEvalNode;
import org.apache.doris.planner.MaterializationNode;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PartitionSortNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.Planner;
import org.apache.doris.planner.RepeatNode;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.planner.TableFunctionNode;
import org.apache.doris.thrift.TAnalyticNode;
import org.apache.doris.thrift.TAnalyticWindowBoundaryType;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TExpr;
import org.apache.doris.thrift.TExprOpcode;
import org.apache.doris.thrift.TOlapScanNode;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TRuntimeFilterType;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.tso.MasterTsoProvider;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class PhysicalPlanTranslatorTest extends TestWithFeService {

    private boolean originalEnableFeatureChangelog;
    private boolean originalEnableTableStream;

    @Override
    protected void runBeforeAll() throws Exception {
        originalEnableFeatureChangelog = Config.enable_feature_changelog;
        originalEnableTableStream = Config.enable_table_stream;
        createDatabase("test_db");
        createTable("create table test_db.t(a int, b int) distributed by hash(a) buckets 3 "
                + "properties('replication_num' = '1');");
        connectContext.getSessionVariable().parallelPipelineTaskNum = 2;
        createTable("create table test_db.partitioned_t(k1 int, p1 int)\n"
                + "duplicate key(k1, p1)\n"
                + "partition by range(`p1`)\n"
                + "(\n"
                + "partition p1 values less than(\"10\"),\n"
                + "partition p2 values less than(\"20\")\n"
                + ")\n"
                + "distributed by hash(k1) buckets 3\n"
                + "properties('replication_num' = '1');");
        Config.enable_feature_changelog = true;
        Config.enable_table_stream = true;
        createTable("create table test_db.changelog_scan_schema_t(\n"
                + "k1 int, k2 int, v1 int, v2 int)\n"
                + "unique key(k1, k2)\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties('replication_num' = '1',"
                + "'enable_unique_key_merge_on_write' = 'true',"
                + "'changelog.enable' = 'true',"
                + "'changelog.need_historical_value' = 'true');");
        createTable("create table test_db.changelog_without_history_t(k int, v int) "
                + "unique key(k) distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true',"
                + "'changelog.enable' = 'true', 'changelog.need_historical_value' = 'false');");
        createTable("create table test_db.sequence_scan_schema_t(\n"
                + "k1 int, k2 int, v1 int, v2 int)\n"
                + "unique key(k1, k2)\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties('replication_num' = '1',"
                + "'enable_unique_key_merge_on_write' = 'false',"
                + "'function_column.sequence_type' = 'int');");
        createTable("create table test_db.sequence_map_scan_schema_t(\n"
                + "k1 bigint, k2 int, v1 int, v2 int, s1 bigint, s2 bigint)\n"
                + "unique key(k1, k2)\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties('replication_num' = '1',"
                + "'enable_unique_key_merge_on_write' = 'false',"
                + "'sequence_mapping.s1' = 'v1',"
                + "'sequence_mapping.s2' = 'v2');");
        // Bump the base table with a real (positive) tso before creating the stream so that the
        // stream records a positive consumption offset at creation time; hasConsumedData() only
        // treats a positive offset as a real baseline, otherwise every partition would be pruned out
        // of the snapshot scan.
        Database database = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_db");
        OlapTable changelogScanSchemaTable =
                (OlapTable) database.getTableOrMetaException("changelog_scan_schema_t");
        bumpPartitionsAndReplicas(changelogScanSchemaTable, 2L, 100L);
        createTable("create stream test_db.changelog_scan_schema_stream "
                + "on table test_db.changelog_scan_schema_t properties('type' = 'append_only')");
        // Advance the base table tso again after the stream is created so the partition has new data
        // beyond the recorded consumption offset, driving the snapshot scan down the rebuild path
        // (base scan wrapped in OlapTableWrapper unioned with the changelog before-image).
        bumpPartitionsAndReplicas(changelogScanSchemaTable, 3L, 200L);
        createTable("create table test_db.t_topn_lazy(c1 int, c2 int, c3 int) "
                + "duplicate key(c1) distributed by hash(c1) buckets 1 "
                + "properties('replication_num' = '1', 'light_schema_change' = 'true');");
        connectContext.getSessionVariable().setDisableNereidsRules("prune_empty_partition");
    }

    @Override
    protected void runAfterAll() {
        Config.enable_feature_changelog = originalEnableFeatureChangelog;
        Config.enable_table_stream = originalEnableTableStream;
    }

    @Test
    public void testOlapPrune() throws Exception {
        LogicalProperties placeHolder = Mockito.mock(LogicalProperties.class);
        OlapTable t1 = PlanConstructor.newOlapTable(0, "t1", 0, KeysType.AGG_KEYS);
        List<String> qualifier = new ArrayList<>();
        qualifier.add("test");
        SlotReference col1 = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                t1, t1.getBaseSchema().get(0), qualifier);
        SlotReference col2 = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                t1, t1.getBaseSchema().get(1), qualifier);
        List<Slot> t1Output = ImmutableList.of(col1, col2);
        LogicalProperties t1Properties = new LogicalProperties(new Supplier<List<Slot>>() {
            @Override
            public List<Slot> get() {
                return t1Output;
            }
        }, new Supplier<DataTrait>() {
            @Override
            public DataTrait get() {
                return DataTrait.EMPTY_TRAIT;
            }
        });
        PhysicalOlapScan scan = new PhysicalOlapScan(StatementScopeIdGenerator.newRelationId(), t1, qualifier,
                t1.getBaseIndexId(), Collections.emptyList(), Collections.emptyList(), null, PreAggStatus.on(),
                ImmutableList.of(), Optional.empty(), t1Properties, Optional.empty(), ImmutableList.of(),
                ImmutableList.of(), ImmutableList.of(), Optional.empty(), Optional.empty(), ImmutableList.of(),
                Optional.empty());
        Literal t1FilterRight = new IntegerLiteral(1);
        Expression t1FilterExpr = new GreaterThan(col1, t1FilterRight);
        PhysicalFilter<PhysicalOlapScan> filter =
                new PhysicalFilter<>(ImmutableSet.of(t1FilterExpr), placeHolder, scan);
        List<NamedExpression> projList = new ArrayList<>();
        projList.add(col2);
        PhysicalProject<PhysicalFilter<PhysicalOlapScan>> project = new PhysicalProject<>(projList,
                placeHolder, filter);
        PlanTranslatorContext planTranslatorContext = new PlanTranslatorContext();
        PhysicalPlanTranslator translator = new PhysicalPlanTranslator(planTranslatorContext, null);
        PlanFragment fragment = translator.visitPhysicalProject(project, planTranslatorContext);
        PlanNode planNode = fragment.getPlanRoot();
        List<OlapScanNode> scanNodeList = new ArrayList<>();
        planNode.collect(OlapScanNode.class, scanNodeList);
        Assertions.assertEquals(2, scanNodeList.get(0).getTupleDesc().getSlots().size());
        Assertions.assertTrue(scanNodeList.get(0).getExtraKeyColumnSlotIds().isEmpty());

        List<NamedExpression> extraKeyProjectList = new ArrayList<>();
        extraKeyProjectList.add(col2);
        PhysicalProject<PhysicalOlapScan> extraKeyProject = new PhysicalProject<>(extraKeyProjectList,
                placeHolder, scan);
        PlanTranslatorContext extraKeyPlanTranslatorContext = new PlanTranslatorContext();
        PhysicalPlanTranslator extraKeyTranslator = new PhysicalPlanTranslator(extraKeyPlanTranslatorContext, null);
        PlanFragment extraKeyFragment = extraKeyTranslator.visitPhysicalProject(extraKeyProject,
                extraKeyPlanTranslatorContext);
        List<OlapScanNode> extraKeyScanNodeList = new ArrayList<>();
        extraKeyFragment.getPlanRoot().collect(OlapScanNode.class, extraKeyScanNodeList);
        OlapScanNode extraKeyScanNode = extraKeyScanNodeList.get(0);
        Assertions.assertEquals(2, extraKeyScanNode.getTupleDesc().getSlots().size());
        Assertions.assertEquals("id", extraKeyScanNode.getTupleDesc().getSlots().get(0).getColumn().getName());
        Assertions.assertEquals("name", extraKeyScanNode.getTupleDesc().getSlots().get(1).getColumn().getName());
        Assertions.assertEquals(1, extraKeyScanNode.getOutputTupleDesc().getSlots().size());
        Assertions.assertEquals("name", extraKeyScanNode.getOutputTupleDesc().getSlots().get(0).getColumn().getName());
        Assertions.assertEquals(1, extraKeyScanNode.getProjectList().size());

        int extraKeySlotId = extraKeyScanNode.getTupleDesc().getSlots().get(0).getId().asInt();
        Assertions.assertEquals(ImmutableSet.of(extraKeySlotId), extraKeyScanNode.getExtraKeyColumnSlotIds());
        Assertions.assertTrue(extraKeyScanNode.getNodeExplainString("", TExplainLevel.NORMAL)
                .contains("EXTRA KEY COLUMNS: id"));
        TPlanNode thriftScanNode = extraKeyScanNode.treeToThrift().getNodes().get(0);
        Assertions.assertTrue(thriftScanNode.olap_scan_node.isSetExtraKeyColumnSlotIds());
        Assertions.assertEquals(ImmutableSet.of(extraKeySlotId),
                thriftScanNode.olap_scan_node.getExtraKeyColumnSlotIds());
    }

    @Test
    public void testChangelogPhysicalScanSchemaDependencies() throws Exception {
        OlapScanNode scanNode = getFirstOlapScanNode(
                "select v1 from test_db.changelog_scan_schema_t"
                        + "@incr(\"incrementType\" = \"MIN_DELTA\")");
        List<String> scanColumns = scanNode.getTupleDesc().getSlots().stream()
                .map(slot -> slot.getColumn().getName())
                .collect(Collectors.toList());

        Assertions.assertTrue(scanColumns.containsAll(ImmutableList.of(
                "k1", "k2", "v1", "v2", Column.generateBeforeColName("v1"),
                Column.generateBeforeColName("v2"),
                Column.CHANGELOG_OP_COL, Column.CHANGELOG_TSO_COL)));
        Assertions.assertFalse(scanColumns.contains(Column.CHANGELOG_LSN_COL));

        Assertions.assertTrue(scanNode.getExtraKeyColumnSlotIds().isEmpty());
        Assertions.assertEquals(ImmutableList.of("v1"), scanNode.getOutputTupleDesc().getSlots().stream()
                .map(slot -> slot.getColumn().getName())
                .collect(Collectors.toList()));

        TPlanNode thriftScanNode = scanNode.treeToThrift().getNodes().get(0);
        Assertions.assertTrue(thriftScanNode.olap_scan_node.isSetChangelogColumnMappings());
        Assertions.assertEquals(2, thriftScanNode.olap_scan_node.getChangelogColumnMappings().getPairsSize());
        Map<Integer, String> slotNames = scanNode.getTupleDesc().getSlots().stream()
                .collect(Collectors.toMap(slot -> slot.getId().asInt(), slot -> slot.getColumn().getName()));
        thriftScanNode.olap_scan_node.getChangelogColumnMappings().getPairs().forEach(pair ->
                Assertions.assertEquals(Column.generateBeforeColName(slotNames.get(pair.getCurrentSlotId())),
                        slotNames.get(pair.getBeforeSlotId())));
        Set<Integer> dependencyUniqueIds = scanNode.getTupleDesc().getSlots().stream()
                .filter(slot -> !slot.getColumn().getName().equals("v1"))
                .map(slot -> slot.getColumn().getUniqueId())
                .collect(Collectors.toSet());
        Assertions.assertTrue(dependencyUniqueIds.stream()
                .noneMatch(thriftScanNode.olap_scan_node.getOutputColumnUniqueIds()::contains));
    }

    @Test
    public void testChangelogScanSchemaSurvivesAddColumn() throws Exception {
        createTable("create table test_db.changelog_plan_ddl(k int, v int) unique key(k)"
                + " distributed by hash(k) buckets 1 properties ('replication_num' = '1',"
                + "'light_schema_change' = 'true', 'enable_unique_key_merge_on_write' = 'true',"
                + "'changelog.enable' = 'true', 'changelog.need_historical_value' = 'true')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test_db")
                .getTableOrMetaException("changelog_plan_ddl");
        bumpPartitionsAndReplicas(table, 2L, 100L);
        List<OlapScanNode> scans = ImmutableList.of(
                getFirstOlapScanNode("select k from test_db.changelog_plan_ddl@incr('incrementType'='DETAIL')"),
                getFirstOlapScanNode("select v from test_db.changelog_plan_ddl@incr('incrementType'='MIN_DELTA')"));
        List<TOlapScanNode> planned = scans.stream().map(scan -> scan.treeToThrift().getNodes().get(0).olap_scan_node)
                .collect(Collectors.toList());
        Assertions.assertEquals(0, planned.get(0).getChangelogColumnMappings().getPairsSize());
        Assertions.assertEquals(1, planned.get(1).getChangelogColumnMappings().getPairsSize());

        alterTableSync("alter table test_db.changelog_plan_ddl add column added int null");
        Assertions.assertTrue(table.getChangelogIndexMeta().getSchemaVersion() > planned.get(0).getSchemaVersion());
        for (int i = 0; i < scans.size(); i++) {
            TOlapScanNode serialized = scans.get(i).treeToThrift().getNodes().get(0).olap_scan_node;
            Assertions.assertEquals(planned.get(i).getColumnsDesc(), serialized.getColumnsDesc());
            Assertions.assertEquals(planned.get(i).getSchemaVersion(), serialized.getSchemaVersion());
            Assertions.assertEquals(planned.get(i).getChangelogColumnMappings(),
                    serialized.getChangelogColumnMappings());
        }
    }

    @Test
    public void testChangelogMatchProjectionUsesMergedRow() throws Exception {
        createTable("create table test_db.changelog_match(k int, body string) unique key(k)"
                + " distributed by hash(k) buckets 1 properties ('replication_num' = '1',"
                + "'enable_unique_key_merge_on_write' = 'true',"
                + "'changelog.enable' = 'true', 'changelog.need_historical_value' = 'true')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test_db")
                .getTableOrMetaException("changelog_match");
        bumpPartitionsAndReplicas(table, 2L, 100L);
        for (String mode : ImmutableList.of("DETAIL", "MIN_DELTA", "APPEND_ONLY")) {
            OlapScanNode scan = getFirstOlapScanNode("select body match_any 'hello' from test_db.changelog_match"
                    + "@incr('incrementType'='" + mode + "')");
            Assertions.assertEquals("APPEND_ONLY".equals(mode), scan.getTupleDesc().getSlots().stream()
                    .anyMatch(slot -> slot.getVirtualColumn() != null), mode);
        }
    }

    @Test
    public void testChangelogMappingsFollowFinalTupleAfterReordering() throws Exception {
        OlapScanNode scan = getFirstOlapScanNode("select v1 from test_db.changelog_scan_schema_t"
                + "@incr(\"incrementType\" = \"MIN_DELTA\")");
        Collections.reverse(scan.getTupleDesc().getSlots());
        Map<Integer, String> namesById = scan.getTupleDesc().getSlots().stream()
                .collect(Collectors.toMap(slot -> slot.getId().asInt(), slot -> slot.getColumn().getName()));
        TPlanNode thrift = scan.treeToThrift().getNodes().get(0);
        Assertions.assertEquals(2, thrift.olap_scan_node.getChangelogColumnMappings().getPairsSize());
        thrift.olap_scan_node.getChangelogColumnMappings().getPairs().forEach(pair ->
                Assertions.assertEquals(Column.generateBeforeColName(namesById.get(pair.getCurrentSlotId())),
                        namesById.get(pair.getBeforeSlotId())));
    }

    @Test
    public void testAppendOnlyChangelogPhysicalScanSchemaDependencies() throws Exception {
        OlapScanNode scanNode = getFirstOlapScanNode(
                "select v1 from test_db.changelog_scan_schema_t"
                        + "@incr(\"incrementType\" = \"APPEND_ONLY\")");
        Set<String> scanColumns = scanNode.getTupleDesc().getSlots().stream()
                .map(slot -> slot.getColumn().getName())
                .collect(Collectors.toSet());
        Assertions.assertEquals(ImmutableSet.of(
                "v1", Column.CHANGELOG_OP_COL, Column.CHANGELOG_TSO_COL), scanColumns);

        Assertions.assertTrue(scanNode.getExtraKeyColumnSlotIds().isEmpty());
    }

    @Test
    public void testDetailWithoutHistoryHasExplicitEmptyMappings() throws Exception {
        OlapScanNode scan = getFirstOlapScanNode("select v from test_db.changelog_without_history_t"
                + "@incr(\"incrementType\" = \"DETAIL\")");
        TPlanNode thrift = scan.treeToThrift().getNodes().get(0);
        Assertions.assertTrue(thrift.olap_scan_node.isSetChangelogColumnMappings());
        Assertions.assertTrue(thrift.olap_scan_node.getChangelogColumnMappings().isSetPairs());
        Assertions.assertTrue(thrift.olap_scan_node.getChangelogColumnMappings().getPairs().isEmpty());
    }

    @Test
    public void testChangelogNestedPruningDependsOnReadMode() throws Exception {
        Database database = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_db");
        OlapTable table = (OlapTable) database.getTableOrMetaException("changelog_scan_schema_t");
        LogicalOlapScan scan = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(),
                new OlapChangelogTableWrapper(table));
        Assertions.assertTrue(scan.withTableScanParams(new TableScanParams(TableScanParams.INCREMENTAL_READ,
                Collections.singletonMap(OlapScanNode.OLAP_INCREMENT_TYPE, "APPEND_ONLY"),
                Collections.emptyList())).supportPruneNestedColumn());
        for (String mode : ImmutableList.of("DETAIL", "MIN_DELTA")) {
            Assertions.assertFalse(scan.withTableScanParams(new TableScanParams(TableScanParams.INCREMENTAL_READ,
                    Collections.singletonMap(OlapScanNode.OLAP_INCREMENT_TYPE, mode),
                    Collections.emptyList())).supportPruneNestedColumn());
        }
    }

    @Test
    public void testMergeSequencePhysicalScanSchemaDependencies() throws Exception {
        OlapScanNode sequenceScan = getFirstOlapScanNode(
                "select v1 from test_db.sequence_scan_schema_t");
        Assertions.assertTrue(sequenceScan.getTupleDesc().getSlots().stream()
                .anyMatch(slot -> slot.getColumn().getName().equals(Column.SEQUENCE_COL)));

        OlapScanNode sequenceMapScan = getFirstOlapScanNode(
                "select v1 from test_db.sequence_map_scan_schema_t");
        Set<String> sequenceMapScanColumns = sequenceMapScan.getTupleDesc().getSlots().stream()
                .map(slot -> slot.getColumn().getName())
                .collect(Collectors.toSet());
        Assertions.assertTrue(sequenceMapScanColumns.containsAll(ImmutableSet.of("k1", "k2", "v1", "s1")));
        Assertions.assertFalse(sequenceMapScanColumns.contains("v2"));
        Assertions.assertFalse(sequenceMapScanColumns.contains("s2"));
    }

    @Test
    public void testSnapshotPhysicalScanSchemaIncludesCommitTso() throws Exception {
        OlapScanNode snapshotMowScan;
        try (MockedStatic<MasterTsoProvider> mockedTso = Mockito.mockStatic(MasterTsoProvider.class)) {
            // Match the fixture's consumed TSO 100 and latest TSO 200 when checking changelog retention.
            mockedTso.when(() -> MasterTsoProvider.getCurrentTso(connectContext)).thenReturn(200L);
            snapshotMowScan = getOlapScanNodes(
                    "select v1 + 1 as projected_v1 from test_db.changelog_scan_schema_stream@snapshot()").stream()
                    .filter(scan -> scan.getOlapTable() instanceof OlapTableWrapper
                            && !(scan.getOlapTable() instanceof OlapChangelogTableWrapper))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("snapshot base scan not found"));
        }
        Set<SlotId> physicalSlotIds = snapshotMowScan.getTupleDesc().getSlots().stream()
                .map(SlotDescriptor::getId)
                .collect(Collectors.toSet());
        Assertions.assertTrue(snapshotMowScan.getTupleDesc().getSlots().stream()
                .map(slot -> slot.getColumn().getName())
                .anyMatch(Column.COMMIT_TSO_COL::equals));
        Assertions.assertTrue(snapshotMowScan.getOutputTupleDesc().getSlots().stream()
                .noneMatch(slot -> slot.getColumn() != null
                        && slot.getColumn().getName().equals(Column.COMMIT_TSO_COL)));

        Set<SlotId> projectionInputSlotIds = Sets.newHashSet();
        for (Expr projection : snapshotMowScan.getProjectList()) {
            Expr.extractSlots(projection, projectionInputSlotIds);
        }
        Assertions.assertTrue(physicalSlotIds.containsAll(projectionInputSlotIds));
    }

    @Test
    public void testLazyMaterializedScanPreservesStorageDependencies() throws Exception {
        int originalThreshold = connectContext.getSessionVariable().topNLazyMaterializationThreshold;
        connectContext.getSessionVariable().topNLazyMaterializationThreshold = 1024;
        try {
            Planner planner = getSQLPlanner(
                    "select v2 from test_db.sequence_scan_schema_t order by k1 limit 1");
            Set<MaterializationNode> materializationNodes = Sets.newHashSet();
            Set<OlapScanNode> scanNodes = Sets.newHashSet();
            for (PlanFragment fragment : planner.getFragments()) {
                PlanNode root = fragment.getPlanRoot();
                if (root != null) {
                    root.collect(MaterializationNode.class, materializationNodes);
                    root.collect(OlapScanNode.class, scanNodes);
                }
            }

            Assertions.assertEquals(1, materializationNodes.size());
            Assertions.assertEquals(1, scanNodes.size());
            OlapScanNode scanNode = scanNodes.iterator().next();
            Assertions.assertTrue(scanNode.getTupleDesc().getSlots().stream()
                    .noneMatch(slot -> slot.getColumn().getName().equals("v2")));
            Set<Integer> dependencyUniqueIds = scanNode.getTupleDesc().getSlots().stream()
                    .filter(slot -> slot.getColumn().getName().equals(Column.SEQUENCE_COL))
                    .map(slot -> slot.getColumn().getUniqueId())
                    .collect(Collectors.toSet());
            Assertions.assertEquals(1, dependencyUniqueIds.size());
            TPlanNode thriftScanNode = scanNode.treeToThrift().getNodes().get(0);
            Assertions.assertTrue(dependencyUniqueIds.stream()
                    .noneMatch(thriftScanNode.olap_scan_node.getOutputColumnUniqueIds()::contains));
        } finally {
            connectContext.getSessionVariable().topNLazyMaterializationThreshold = originalThreshold;
        }
    }

    @Test
    public void testAggNeedsFinalize() throws Exception {
        String querySql = "select b from test_db.t group by b";
        Planner planner = getSQLPlanner(querySql);
        Assertions.assertNotNull(planner);

        List<PlanFragment> fragments = planner.getFragments();
        Assertions.assertNotNull(fragments);
        Assertions.assertFalse(fragments.isEmpty());

        List<AggregationNode> aggNodes = new ArrayList<>();
        for (PlanFragment fragment : fragments) {
            PlanNode root = fragment.getPlanRoot();
            if (root != null) {
                root.collect(AggregationNode.class, aggNodes);
            }
        }
        Assertions.assertEquals(2, aggNodes.size());
        Field needsFinalizeField = AggregationNode.class.getDeclaredField("needsFinalize");
        needsFinalizeField.setAccessible(true);
        AggregationNode upperAggNode = aggNodes.get(0);
        AggregationNode lowerAggNode = aggNodes.get(1);

        boolean lowerNeedsFinalize = needsFinalizeField.getBoolean(lowerAggNode);
        Assertions.assertFalse(lowerNeedsFinalize,
                "lower AggregationNode needsFinalize should be false");
        boolean upperNeedsFinalize = needsFinalizeField.getBoolean(upperAggNode);
        Assertions.assertTrue(upperNeedsFinalize,
                "upper AggregationNode needsFinalize should be true");
    }

    @Test
    public void testNereidsOlapScanCarryPartitionPredicateSignal() throws Exception {
        OlapScanNode filteredScanNode = getFirstOlapScanNode(
                "select * from test_db.partitioned_t where p1 = 1");
        Assertions.assertTrue(filteredScanNode.hasPartitionPredicate());

        OlapScanNode manuallyPartitionedScanNode = getFirstOlapScanNode(
                "select * from test_db.partitioned_t partition(p1)");
        Assertions.assertTrue(manuallyPartitionedScanNode.hasPartitionPredicate());

        OlapScanNode nonPartitionFilteredScanNode = getFirstOlapScanNode(
                "select * from test_db.partitioned_t where k1 = 1");
        Assertions.assertFalse(nonPartitionFilteredScanNode.hasPartitionPredicate());
    }

    @Test
    public void testRfPartitionPruneSnapshotSurvivesEnablementChange() throws Exception {
        int oldRuntimeFilterType = connectContext.getSessionVariable().getRuntimeFilterType();
        boolean oldEnablePartitionPrune =
                connectContext.getSessionVariable().isEnableRuntimeFilterPartitionPrune();
        boolean oldEnableRuntimeFilterPrune =
                connectContext.getSessionVariable().isEnableRuntimeFilterPrune();
        boolean oldDisableJoinReorder = connectContext.getSessionVariable().isDisableJoinReorder();
        try {
            connectContext.getSessionVariable().setRuntimeFilterType(TRuntimeFilterType.MIN_MAX.getValue());
            connectContext.getSessionVariable().setEnableRuntimeFilterPartitionPrune(true);
            connectContext.getSessionVariable().setEnableRuntimeFilterPrune(false);
            connectContext.getSessionVariable().setDisableJoinReorder(true);

            Planner planner = getSQLPlanner("select p.* from test_db.partitioned_t p "
                    + "join [broadcast] test_db.t d on p.p1 = d.a");
            List<OlapScanNode> scanNodes = new ArrayList<>();
            for (PlanFragment fragment : planner.getFragments()) {
                PlanNode root = fragment.getPlanRoot();
                if (root != null) {
                    root.collect(OlapScanNode.class, scanNodes);
                }
            }
            OlapScanNode partitionedScan = scanNodes.stream()
                    .filter(scan -> scan.getOlapTable().getName().equals("partitioned_t"))
                    .findFirst()
                    .orElseThrow();
            Assertions.assertEquals(2, partitionedScan.getSelectedPartitionIds().size());

            connectContext.getSessionVariable().setEnableRuntimeFilterPartitionPrune(false);
            TPlanNode thriftScanNode = partitionedScan.treeToThrift().getNodes().get(0);

            Assertions.assertTrue(thriftScanNode.olap_scan_node.isSetPartitionBoundaries());
            Assertions.assertEquals(Sets.newHashSet(partitionedScan.getSelectedPartitionIds()),
                    thriftScanNode.olap_scan_node.getPartitionBoundaries().stream()
                            .map(boundary -> boundary.getPartitionId())
                            .collect(Collectors.toSet()));
        } finally {
            connectContext.getSessionVariable().setRuntimeFilterType(oldRuntimeFilterType);
            connectContext.getSessionVariable().setEnableRuntimeFilterPartitionPrune(oldEnablePartitionPrune);
            connectContext.getSessionVariable().setEnableRuntimeFilterPrune(oldEnableRuntimeFilterPrune);
            connectContext.getSessionVariable().setDisableJoinReorder(oldDisableJoinReorder);
        }
    }

    @Test
    public void testNereidsFileScanCarryPartitionPredicateSignal() throws Exception {
        PhysicalFileScan fileScan = Mockito.mock(PhysicalFileScan.class);
        PlanTranslatorContext context = new PlanTranslatorContext();
        PhysicalPlanTranslator translator = new PhysicalPlanTranslator(context, null);
        TestScanNode scanNode = new TestScanNode();

        Mockito.when(fileScan.getId()).thenReturn(1);
        Mockito.when(fileScan.getRelationId()).thenReturn(RelationId.createGenerator().getNextId());
        Mockito.when(fileScan.hasPartitionPredicate()).thenReturn(true);
        Mockito.when(fileScan.getStats()).thenReturn(null);

        Method method = PhysicalPlanTranslator.class.getDeclaredMethod("getPlanFragmentForPhysicalFileScan",
                PhysicalFileScan.class, PlanTranslatorContext.class, ScanNode.class);
        method.setAccessible(true);
        method.invoke(translator, fileScan, context, scanNode);

        Assertions.assertTrue(scanNode.hasPartitionPredicate());
    }

    @Test
    public void testRepeatInputOutputOrder() throws Exception {
        String sql = "select grouping(a), grouping(b), grouping_id(a, b), sum(a + 2 * b), sum(a + 3 * b) + grouping_id(b, a, b), b, a, b, a"
                + " from test_db.t"
                + " group by grouping sets((a, b), (), (b), (a, b), (a + b), (a * b))";
        PlanChecker.from(connectContext).checkPlannerResult(sql, new Consumer<NereidsPlanner>() {
            @Override
            public void accept(NereidsPlanner planner) {
                Set<RepeatNode> repeatNodes = Sets.newHashSet();
                for (PlanFragment fragment : planner.getFragments()) {
                    PlanNode plan = fragment.getPlanRoot();
                    if (plan != null) {
                        plan.collect(RepeatNode.class, repeatNodes);
                    }
                }
                Assertions.assertEquals(1, repeatNodes.size());
                RepeatNode repeatNode = repeatNodes.iterator().next();
                GroupingInfo groupingInfo = repeatNode.getGroupingInfo();
                List<Expr> preRepeatExprs = groupingInfo.getPreRepeatExprs();
                TupleDescriptor outputs = groupingInfo.getOutputTupleDesc();
                for (int i = 0; i < preRepeatExprs.size(); i++) {
                    Expr inputExpr = preRepeatExprs.get(i);
                    Assertions.assertInstanceOf(SlotRef.class, inputExpr);
                    Column inputColumn = ((SlotRef) inputExpr).getColumn();
                    Column outputColumn = outputs.getSlots().get(i).getColumn();
                    Assertions.assertEquals(inputColumn, outputColumn);
                }
            }
        });
    }

    @Test
    public void testPartitionTopNPrunesPartitionKeyFromSortInfo() throws Exception {
        connectContext.getSessionVariable().setEnablePartitionTopN(true);
        String sql = "select * from (select a, b, rank() over(partition by a order by a, b) as rk "
                + "from test_db.t) t where rk <= 1";
        Planner planner = getSQLPlanner(sql);
        Assertions.assertNotNull(planner);

        List<PartitionSortNode> partitionSortNodes = new ArrayList<>();
        for (PlanFragment fragment : planner.getFragments()) {
            PlanNode root = fragment.getPlanRoot();
            if (root != null) {
                root.collect(PartitionSortNode.class, partitionSortNodes);
            }
        }
        Assertions.assertFalse(partitionSortNodes.isEmpty());

        Field sortInfoField = PartitionSortNode.class.getDeclaredField("info");
        sortInfoField.setAccessible(true);
        SortInfo sortInfo = (SortInfo) sortInfoField.get(partitionSortNodes.get(0));
        List<Expr> orderingExprs = sortInfo.getOrderingExprs();
        Assertions.assertEquals(1, orderingExprs.size());
        // The redundant partition key `a` must be pruned, leaving exactly the slot `b`. Assert the slot
        // identity directly: a substring check on the WITH_TABLE-rendered SQL would false-pass because the
        // table prefix `test_db` already contains the letter "b".
        Expr orderingExpr = orderingExprs.get(0);
        Assertions.assertInstanceOf(SlotRef.class, orderingExpr);
        Assertions.assertEquals("b", ((SlotRef) orderingExpr).getColumnName());
        Assertions.assertNotEquals("a", ((SlotRef) orderingExpr).getColumnName());
    }

    private OlapScanNode getFirstOlapScanNode(String sql) throws Exception {
        return getOlapScanNodes(sql).get(0);
    }

    private List<OlapScanNode> getOlapScanNodes(String sql) throws Exception {
        Planner planner = getSQLPlanner(sql);
        Assertions.assertNotNull(planner);
        List<OlapScanNode> scanNodes = new ArrayList<>();
        for (PlanFragment fragment : planner.getFragments()) {
            PlanNode root = fragment.getPlanRoot();
            if (root != null) {
                root.collect(OlapScanNode.class, scanNodes);
            }
        }
        Assertions.assertFalse(scanNodes.isEmpty());
        return scanNodes;
    }

    private static void bumpPartitionsAndReplicas(OlapTable table, long newVersion, long tso) {
        for (Partition partition : table.getPartitions()) {
            long timestamp = System.currentTimeMillis();
            partition.setVisibleVersionAndTime(newVersion, timestamp, tso);
            partition.setNextVersion(newVersion + 1);
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
                for (Tablet tablet : index.getTablets()) {
                    for (Replica replica : tablet.getReplicas()) {
                        replica.updateVersion(newVersion);
                    }
                }
            }
        }
    }

    private static final class TestScanNode extends ScanNode {
        private TestScanNode() {
            super(new PlanNodeId(0), new TupleDescriptor(new TupleId(0)), "TEST_SCAN_NODE", ScanContext.EMPTY);
        }

        @Override
        protected void createScanRangeLocations() throws UserException {
        }

        @Override
        public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
            return Collections.emptyList();
        }
    }

    @Test
    public void testCanUseRowStoreForLazySlots() {
        Column distinctA = new Column("a", org.apache.doris.catalog.Type.INT);
        distinctA.setUniqueId(1);
        Column distinctB = new Column("b", org.apache.doris.catalog.Type.INT);
        distinctB.setUniqueId(2);
        Column sharedVariant = new Column("kv", org.apache.doris.catalog.Type.VARIANT);
        sharedVariant.setUniqueId(3);
        Column hidden = new Column("hidden", org.apache.doris.catalog.Type.INT);
        hidden.setUniqueId(4);
        hidden.setIsVisible(false);

        SlotReference hiddenSlot = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(),
                null, hidden, "alias", ImmutableList.of());
        SlotReference distinctSlotA = new SlotReference(StatementScopeIdGenerator.newExprId(), "a",
                IntegerType.INSTANCE, true, ImmutableList.of(), null, distinctA, null, distinctA);
        SlotReference distinctSlotB = new SlotReference(StatementScopeIdGenerator.newExprId(), "b",
                IntegerType.INSTANCE, true, ImmutableList.of(), null, distinctB, null, distinctB);
        SlotReference variantRootSlot = new SlotReference(StatementScopeIdGenerator.newExprId(), "kv",
                org.apache.doris.nereids.types.VariantType.INSTANCE, true, ImmutableList.of(),
                null, sharedVariant, null, sharedVariant);
        SlotReference singleVariantSubColumnSlot = new SlotReference(StatementScopeIdGenerator.newExprId(), "kv",
                org.apache.doris.nereids.types.VariantType.INSTANCE, true, ImmutableList.of(),
                null, sharedVariant, null, sharedVariant, ImmutableList.of("ssl"));
        SlotReference variantSubColumnSlot = new SlotReference(StatementScopeIdGenerator.newExprId(), "kv",
                org.apache.doris.nereids.types.VariantType.INSTANCE, true, ImmutableList.of(),
                null, sharedVariant, null, sharedVariant, ImmutableList.of("ssl"));

        Assertions.assertTrue(PhysicalPlanTranslator.canUseRowStoreForLazySlots(
                ImmutableList.of(distinctSlotA, distinctSlotB)));
        Assertions.assertFalse(PhysicalPlanTranslator.canUseRowStoreForLazySlots(
                ImmutableList.of(hiddenSlot)));
        Assertions.assertFalse(PhysicalPlanTranslator.canUseRowStoreForLazySlots(
                ImmutableList.of(distinctSlotA, hiddenSlot)));
        Assertions.assertFalse(PhysicalPlanTranslator.canUseRowStoreForLazySlots(
                ImmutableList.of(singleVariantSubColumnSlot)));
        Assertions.assertFalse(PhysicalPlanTranslator.canUseRowStoreForLazySlots(
                ImmutableList.of(variantRootSlot, variantSubColumnSlot)));
    }

    @Test
    public void testRootFragmentOutputExprsUseFinalAggregateTuple() throws Exception {
        Planner planner = getSQLPlanner("select count(*) from test_db.t");
        PlanFragment rootFragment = planner.getFragments().get(0);

        Assertions.assertEquals(1, rootFragment.getOutputExprs().size());
        Assertions.assertInstanceOf(AggregationNode.class, rootFragment.getPlanRoot());
        Assertions.assertInstanceOf(SlotRef.class, rootFragment.getOutputExprs().get(0));

        AggregationNode aggregationNode = (AggregationNode) rootFragment.getPlanRoot();
        SlotRef outputExpr = (SlotRef) rootFragment.getOutputExprs().get(0);
        TupleDescriptor outputTuple = planner.getDescTable().getTupleDesc(aggregationNode.getOutputTupleIds().get(0));

        Assertions.assertEquals(outputTuple.getSlots().get(0).getId(), outputExpr.getDesc().getId());
    }

    @Test
    public void testRootFragmentOutputExprsPruneTopNOrderByOnlySlots() throws Exception {
        Planner planner = getSQLPlanner(
                "select Status from tasks('type'='mv') order by CreateTime desc limit 1");
        PlanFragment rootFragment = planner.getFragments().get(0);

        Assertions.assertEquals(1, rootFragment.getOutputExprs().size());
        Assertions.assertInstanceOf(SlotRef.class, rootFragment.getOutputExprs().get(0));
        Assertions.assertEquals("Status", ((SlotRef) rootFragment.getOutputExprs().get(0)).getColumnName());
    }

    @Test
    public void testCountDistinctNullFragmentOutputExprsAreBound() throws Exception {
        Planner planner = getSQLPlanner("select count(distinct NULL) from test_db.t");

        Assertions.assertNotNull(planner);
        Assertions.assertFalse(planner.getFragments().isEmpty());
        Assertions.assertEquals(1, planner.getFragments().get(0).getOutputExprs().size());
        Assertions.assertInstanceOf(SlotRef.class, planner.getFragments().get(0).getOutputExprs().get(0));

        for (PlanFragment fragment : planner.getFragments()) {
            if (fragment.getOutputExprs() == null) {
                continue;
            }
            for (Expr outputExpr : fragment.getOutputExprs()) {
                Assertions.assertNotNull(outputExpr);
            }
        }
    }

    @Test
    public void testComputedProjectionAboveDeferredTopNIsTranslated() throws Exception {
        boolean originEnableTwoPhaseReadOpt = connectContext.getSessionVariable().enableTwoPhaseReadOpt;
        long originTopnOptLimitThreshold = connectContext.getSessionVariable().topnOptLimitThreshold;
        int originTopnLazyMaterializationThreshold =
                connectContext.getSessionVariable().topNLazyMaterializationThreshold;
        try {
            connectContext.getSessionVariable().enableTwoPhaseReadOpt = true;
            connectContext.getSessionVariable().topnOptLimitThreshold = 1000;
            connectContext.getSessionVariable().topNLazyMaterializationThreshold = -1;

            String sql = "select c1 + 1, c2 + 1 from "
                    + "(select c1, c2 from test_db.t_topn_lazy order by c1 limit 10) t";
            PlanChecker checker = PlanChecker.from(connectContext)
                    .analyze(sql)
                    .rewrite()
                    .implement();
            PhysicalPlan plan = checker.getPhysicalPlan();
            plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
            PlanFragment rootFragment = new PhysicalPlanTranslator(
                    new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);

            Assertions.assertEquals(2, rootFragment.getOutputExprs().size());
            rootFragment.getOutputExprs().forEach(Assertions::assertNotNull);
            Assertions.assertTrue(rootFragment.getOutputExprs().stream().allMatch(SlotRef.class::isInstance));
            Assertions.assertNotNull(rootFragment.getPlanRoot().getProjectList());
            Assertions.assertEquals(2, rootFragment.getPlanRoot().getProjectList().size());
            Assertions.assertTrue(rootFragment.getPlanRoot().getProjectList().stream()
                    .allMatch(ArithmeticExpr.class::isInstance));
        } finally {
            connectContext.getSessionVariable().enableTwoPhaseReadOpt = originEnableTwoPhaseReadOpt;
            connectContext.getSessionVariable().topnOptLimitThreshold = originTopnOptLimitThreshold;
            connectContext.getSessionVariable().topNLazyMaterializationThreshold =
                    originTopnLazyMaterializationThreshold;
        }
    }

    @Test
    public void testTableFunctionChildPruning() throws Exception {
        createTable("create table test_db.tf_pruning(id int, arr array<int>, k int) "
                + "duplicate key(id) distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        String from = " from test_db.tf_pruning t, unnest(t.arr) u(x)";
        // Both counts drop the child tuple. Only COUNT(x) reads the generated slot.
        // In both plans the serialized UNNEST call must still resolve arr against the child.
        for (String count : ImmutableList.of("count(x)", "count(*)")) {
            Planner planner = getSQLPlanner("select " + count + from + " where t.id > 100");
            TableFunctionNode node = getTableFunctionNode(planner);
            TPlanNode plan = node.treeToThrift().getNodes().get(0);
            Assertions.assertTrue(plan.table_function_node.isSetChildSlotIds());
            Assertions.assertTrue(plan.table_function_node.getChildSlotIds().isEmpty());
            Assertions.assertEquals(1, node.getTupleIds().size());
            SlotDescriptor result = planner.getDescTable().getTupleDesc(node.getTupleIds().get(0)).getSlots().get(0);
            Assertions.assertEquals(count.equals("count(*)") ? 0 : 1, plan.table_function_node.getOutputSlotIdsSize());
            int argument = plan.table_function_node.getFnCallExprList().get(0).nodes.get(1).slot_ref.slot_id;
            Assertions.assertNotEquals(result.getId().asInt(), argument);
            Assertions.assertTrue(node.getChild(0).getOutputTupleIds().stream()
                    .flatMap(id -> planner.getDescTable().getTupleDesc(id).getSlots().stream())
                    .anyMatch(slot -> slot.getId().asInt() == argument));
        }

        // k is needed only by ON. The source list must identify the child's k while
        // the serialized predicate must reference the new k in the expanded row.
        Planner outer = getSQLPlanner("select count(*) from test_db.tf_pruning t "
                + "left join lateral unnest(t.arr) u(x) on x > t.k");
        TableFunctionNode node = getTableFunctionNode(outer);
        TPlanNode plan = node.treeToThrift().getNodes().get(0);
        Assertions.assertEquals(2, node.getTupleIds().size());
        List<SlotDescriptor> retained = outer.getDescTable().getTupleDesc(node.getTupleIds().get(0)).getSlots();
        Assertions.assertEquals(1, retained.size());
        Assertions.assertEquals("k", retained.get(0).getLabel());
        int output = retained.get(0).getId().asInt();
        Assertions.assertEquals(1, plan.table_function_node.getChildSlotIdsSize());
        Assertions.assertNotEquals(output, plan.table_function_node.getChildSlotIds().get(0).intValue());
        Assertions.assertTrue(plan.table_function_node.getExpandConjuncts().get(0).nodes.stream()
                .anyMatch(expr -> expr.slot_ref != null && expr.slot_ref.slot_id == output));

        TableFunctionNode full = getTableFunctionNode(getSQLPlanner("select id, arr, k, x" + from));
        Assertions.assertFalse(full.treeToThrift().getNodes().get(0).table_function_node.isSetChildSlotIds());
    }

    @Test
    public void testTableFunctionCteProjectionOwnership() throws Exception {
        createTable("create table test_db.tf_cte(id int, n int) "
                + "duplicate key(id) distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        String generate = " from test_db.tf_cte lateral view explode_numbers(n) v as x) ";
        // Both consumers must see the shared [id, n, x], even if the first sink only reads x.
        TableFunctionNode shared = getTableFunctionNode(getSQLPlanner("with c as (select *" + generate
                + "select x + 1 from c union all select id + n from c"));
        Assertions.assertFalse(shared.treeToThrift().getNodes().get(0).table_function_node.isSetChildSlotIds());
        Assertions.assertEquals(2, shared.getTupleIds().size());

        // A project inside the producer can still remove n before the fragment is shared.
        TableFunctionNode pruned = getTableFunctionNode(getSQLPlanner("with c as (select id, x" + generate
                + "select x + 1 from c union all select id + 2 from c"));
        Assertions.assertEquals(1, pruned.treeToThrift().getNodes().get(0).table_function_node.getChildSlotIdsSize());
    }

    private TableFunctionNode getTableFunctionNode(Planner planner) {
        Set<TableFunctionNode> nodes = Sets.newHashSet();
        for (PlanFragment fragment : planner.getFragments()) {
            fragment.getPlanRoot().collect(TableFunctionNode.class, nodes);
        }
        Assertions.assertEquals(1, nodes.size());
        return nodes.iterator().next();
    }

    @Test
    public void testRangeIntervalFrameTranslation() throws Exception {
        createTable("create table test_db.range_interval_t(id int, grp int, ts datetime null, dt date null, val int null)"
                + " distributed by hash(id) buckets 1 properties('replication_num' = '1');");

        // ascending: PRECEDING subtracts the interval, FOLLOWING adds it
        PlanChecker.from(connectContext).checkPlannerResult(
                "select sum(val) over (partition by grp order by ts "
                        + "range between interval '2' day preceding and interval '1' day following) "
                        + "from test_db.range_interval_t",
                planner -> {
                    TAnalyticNode node = findAnalyticNode(planner);
                    Assertions.assertTrue(node.getWindow().isOrderByIsAscending());
                    Assertions.assertEquals(TAnalyticWindowBoundaryType.PRECEDING,
                            node.getWindow().getWindowStart().getType());
                    Assertions.assertEquals(TAnalyticWindowBoundaryType.FOLLOWING,
                            node.getWindow().getWindowEnd().getType());
                    assertIntervalBound(node, 0, TExprOpcode.TIMESTAMP_DAYS_SUB, 2);
                    assertIntervalBound(node, 1, TExprOpcode.TIMESTAMP_DAYS_ADD, 1);
                });

        // descending: PRECEDING adds the interval and FOLLOWING subtracts it
        PlanChecker.from(connectContext).checkPlannerResult(
                "select sum(val) over (partition by grp order by ts desc "
                        + "range between interval '2' day preceding and interval '1' day following) "
                        + "from test_db.range_interval_t",
                planner -> {
                    TAnalyticNode node = findAnalyticNode(planner);
                    Assertions.assertFalse(node.getWindow().isOrderByIsAscending());
                    assertIntervalBound(node, 0, TExprOpcode.TIMESTAMP_DAYS_ADD, 2);
                    assertIntervalBound(node, 1, TExprOpcode.TIMESTAMP_DAYS_SUB, 1);
                });

        // descending with UNBOUNDED FOLLOWING: the standardization rewrites the frame by
        // reversing the sort direction and swapping the boundaries, which keeps the boundary
        // expressions consistent with the (now ascending) order by column
        PlanChecker.from(connectContext).checkPlannerResult(
                "select sum(val) over (partition by grp order by ts desc "
                        + "range between interval '1' day preceding and unbounded following) "
                        + "from test_db.range_interval_t",
                planner -> {
                    TAnalyticNode node = findAnalyticNode(planner);
                    Assertions.assertTrue(node.getWindow().isOrderByIsAscending());
                    Assertions.assertFalse(node.getWindow().isSetWindowStart());
                    Assertions.assertEquals(TAnalyticWindowBoundaryType.FOLLOWING,
                            node.getWindow().getWindowEnd().getType());
                    assertIntervalBound(node, 1, TExprOpcode.TIMESTAMP_DAYS_ADD, 1);
                });

        // CURRENT ROW and UNBOUNDED PRECEDING mixed with an INTERVAL offset
        PlanChecker.from(connectContext).checkPlannerResult(
                "select sum(val) over (partition by grp order by dt "
                        + "range between unbounded preceding and interval '1' month preceding) "
                        + "from test_db.range_interval_t",
                planner -> {
                    TAnalyticNode node = findAnalyticNode(planner);
                    Assertions.assertFalse(node.getWindow().isSetWindowStart());
                    assertIntervalBound(node, 1, TExprOpcode.TIMESTAMP_MONTHS_SUB, 1);
                });

        // the order key repeats the partition key; it must survive EliminateOrderByKey because
        // the frame bounds are computed from it
        PlanChecker.from(connectContext).checkPlannerResult(
                "select sum(val) over (partition by ts order by ts "
                        + "range between interval '1' day preceding and current row) "
                        + "from test_db.range_interval_t",
                planner -> assertIntervalBound(findAnalyticNode(planner), 0, TExprOpcode.TIMESTAMP_DAYS_SUB, 1));

        // the backend has no INT offset signature for minutes_* and seconds_*
        PlanChecker.from(connectContext).checkPlannerResult(
                "select sum(val) over (partition by grp order by ts "
                        + "range between interval '90' second preceding and interval '30' minute following) "
                        + "from test_db.range_interval_t",
                planner -> {
                    TAnalyticNode node = findAnalyticNode(planner);
                    assertIntervalBound(node, 0, TExprOpcode.TIMESTAMP_SECONDS_SUB, 90);
                    assertIntervalBound(node, 1, TExprOpcode.TIMESTAMP_MINUTES_ADD, 30);
                    for (TExpr bound : node.getRangeBetweenOffsetExprs()) {
                        Assertions.assertTrue(bound.getNodes().stream().anyMatch(expr -> expr.isSetIntLiteral()
                                && expr.getType().getTypes().get(0).getScalarType().getType()
                                        == TPrimitiveType.BIGINT));
                    }
                });
    }

    private void assertIntervalBound(TAnalyticNode node, int index, TExprOpcode opcode, long offset) {
        Assertions.assertEquals(2, node.getRangeBetweenOffsetExprsSize());
        TExpr bound = node.getRangeBetweenOffsetExprs().get(index);
        Assertions.assertTrue(bound.getNodes().stream().anyMatch(expr -> expr.getOpcode() == opcode));
        Assertions.assertTrue(bound.getNodes().stream().anyMatch(expr ->
                expr.isSetIntLiteral() && expr.getIntLiteral().getValue() == offset));
    }

    private TAnalyticNode findAnalyticNode(NereidsPlanner planner) {
        Set<AnalyticEvalNode> nodes = Sets.newHashSet();
        for (PlanFragment fragment : planner.getFragments()) {
            PlanNode plan = fragment.getPlanRoot();
            if (plan != null) {
                plan.collect(AnalyticEvalNode.class, nodes);
            }
        }
        Assertions.assertEquals(1, nodes.size());
        return nodes.iterator().next().treeToThrift().getNodes().get(0).getAnalyticNode();
    }
}
