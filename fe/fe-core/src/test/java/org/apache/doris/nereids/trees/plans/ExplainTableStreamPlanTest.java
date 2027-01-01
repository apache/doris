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

package org.apache.doris.nereids.trees.plans;

import org.apache.doris.analysis.CaseExpr;
import org.apache.doris.analysis.Expr;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate.PartitionUpdate;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.mtmv.ivm.IvmRewriteContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.processor.post.PlanPostProcessors;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.rewrite.NormalizeOlapTableStreamScan;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.MaterializationNode;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TChangelogScanType;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TMaterializationNode;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.tso.TSOTimestamp;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * UTs for table stream query plan, including
 * virtual column alias injection and partition id/version.
 */
public class ExplainTableStreamPlanTest extends TestWithFeService {

    private final NereidsParser parser = new NereidsParser();

    @Override
    public void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.allow_replica_on_same_host = true;
        Config.enable_table_stream = true;
        Config.enable_feature_changelog = true;

        createDatabase("test_stream");
        connectContext.setDatabase("test_stream");

        String createBaseTable = "create table test_stream.tbl_stream_base (\n"
                + "  k1 int,\n"
                + "  k2 int not null\n"
                + ")\n"
                + "unique key(k1)\n"
                + "partition by range(k1)\n"
                + "(partition p1 values less than (\"100\"),\n"
                + " partition p2 values less than (\"200\"))\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\"=\"1\","
                + "\"enable_unique_key_merge_on_write\"=\"true\","
                + "\"changelog.enable\"=\"true\","
                // Offset/plan tests below deliberately use historical timestamps.
                + "\"changelog.ttl_seconds\"=\"9223372036854775807\","
                + "\"changelog.need_historical_value\"=\"true\")";
        createTable(createBaseTable);

        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        // Bump base table partition + replica versions to a value larger than the initial version
        // before creating s1 so that s1 populates historicalPartitionTSO (history path).
        bumpPartitionsAndReplicas(baseTable, 1001L);

        String createStream = "create stream if not exists test_stream.s1 on table test_stream.tbl_stream_base\n"
                + "properties('show_initial_rows' = 'true')";
        createTable(createStream);

        // Create another stream s2 without showing initial rows, then bump versions again so
        // s2 has incremental data (no historicalPartitionTSO).
        String createIncrementalStream =
                "create stream if not exists test_stream.s2 on table test_stream.tbl_stream_base\n"
                        + "properties('show_initial_rows' = 'false')";
        createTable(createIncrementalStream);
        bumpPartitionsAndReplicas(baseTable, 2002L);

        createTable("create table test_stream.snapshot_direct (k int, score int, payload string, "
                + "index idx_payload(payload) using inverted) unique key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', 'light_schema_change'='true', "
                + "'enable_unique_key_merge_on_write'='true', 'changelog.enable'='true')");
        OlapTable directBase = (OlapTable) db.getTableOrMetaException("snapshot_direct");
        bumpPartitionsAndReplicas(directBase, 2L);
        createStreamForSnapshotTest("s_direct", directBase);

        // A stream with a partition that has no consumption baseline: p2 is still empty when the stream is
        // created, so it is recorded with the sentinel offset, and only gets data afterwards. p1 has data
        // before and after, so it has a real offset and data after it.
        createTable("create table test_stream.tbl_stream_unconsumed (k1 int, k2 int not null) unique key(k1)\n"
                + "partition by range(k1) (partition p1 values less than (\"100\"),"
                + " partition p2 values less than (\"200\"))\n"
                + "distributed by hash(k1) buckets 1 properties(\"replication_num\"=\"1\","
                + "\"enable_unique_key_merge_on_write\"=\"true\",\"changelog.enable\"=\"true\","
                + "\"changelog.ttl_seconds\"=\"9223372036854775807\",\"changelog.need_historical_value\"=\"true\")");
        OlapTable unconsumedBaseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_unconsumed");
        bumpPartitionAndReplicas(unconsumedBaseTable.getPartition("p1"), 1001L);
        createTable("create stream if not exists test_stream.s_unconsumed on table test_stream.tbl_stream_unconsumed"
                + " properties('show_initial_rows' = 'false')");
        bumpPartitionsAndReplicas(unconsumedBaseTable, 2002L);

        String createDuplicateBaseTable = "create table test_stream.tbl_dup_stream_base (\n"
                + "  k1 int,\n"
                + "  k2 int not null\n"
                + ")\n"
                + "duplicate key(k1)\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\"=\"1\","
                + "\"changelog.enable\"=\"true\")";
        createTable(createDuplicateBaseTable);
        createTable("create table test_stream.tbl_dup_stream_ttl (k1 int, k2 int) "
                + "duplicate key(k1) distributed by hash(k1) buckets 1 properties("
                + "\"replication_num\"=\"1\",\"changelog.enable\"=\"true\","
                + "\"changelog.ttl_seconds\"=\"10\")");
        OlapTable duplicateBaseTable = (OlapTable) db.getTableOrMetaException("tbl_dup_stream_base");
        bumpPartitionsAndReplicas(duplicateBaseTable, 1001L);
        String createDuplicateInitialStream =
                "create stream if not exists test_stream.s_dup_initial on table test_stream.tbl_dup_stream_base\n"
                        + "properties('show_initial_rows' = 'true')";
        createTable(createDuplicateInitialStream);
        bumpPartitionsAndReplicas(duplicateBaseTable, 2002L);
        String createDuplicateStream =
                "create stream if not exists test_stream.s_dup on table test_stream.tbl_dup_stream_base\n"
                        + "properties('show_initial_rows' = 'false')";
        createTable(createDuplicateStream);

        // A stream on a duplicate-key table with a TTL, and data after its offset. bumpPartitionsAndReplicas
        // stamps a wall-clock millisecond as the partition TSO, far below a TSO composed from the current time,
        // so under such a reference the offset is expired.
        createTable("create table test_stream.tbl_dup_stream_ttl_offset (k1 int, k2 int) "
                + "duplicate key(k1) distributed by hash(k1) buckets 1 properties("
                + "\"replication_num\"=\"1\",\"changelog.enable\"=\"true\","
                + "\"changelog.ttl_seconds\"=\"10\")");
        OlapTable duplicateTtlTable = (OlapTable) db.getTableOrMetaException("tbl_dup_stream_ttl_offset");
        bumpPartitionsAndReplicas(duplicateTtlTable, 1001L);
        createTable("create stream if not exists test_stream.s_dup_ttl"
                + " on table test_stream.tbl_dup_stream_ttl_offset properties('show_initial_rows' = 'false')");
        bumpPartitionsAndReplicas(duplicateTtlTable, 2002L);
    }

    private static void bumpPartitionsAndReplicas(OlapTable table, long newVersion) {
        for (Partition partition : table.getPartitions()) {
            bumpPartitionAndReplicas(partition, newVersion);
        }
    }

    private static void bumpPartitionAndReplicas(Partition partition, long newVersion) {
        // Use the same timestamp value as both visibleVersionTime and tso to simulate a
        // transactional commit advancing partition.tso (the dedicated commit-tso field).
        // Without populating tso explicitly, non-transactional setters leave it as -1
        // which would make the stream consider the partition fully consumed.
        long ts = System.currentTimeMillis();
        partition.setVisibleVersionAndTime(newVersion, ts, ts);
        partition.setNextVersion(newVersion + 1);
        for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
            for (Tablet tablet : index.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    replica.updateVersion(newVersion);
                }
            }
        }
    }

    @Test
    public void testVirtualColumnAliasInjection1() throws Exception {
        String sql = "select __DORIS_STREAM_SEQUENCE_COL__, __DORIS_STREAM_CHANGE_TYPE_COL__ from test_stream.s1";

        Plan rewritePlan = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .getCascadesContext()
                .getRewritePlan();

        LogicalProject<?> project = findFirstLogicalProject(rewritePlan);
        Assertions.assertNotNull(project);
        List<NamedExpression> projects = project.getProjects();
        Assertions.assertEquals(2, projects.size());

        Alias seqAlias = (Alias) projects.get(0);
        Assertions.assertEquals(Column.STREAM_SEQ_COL, seqAlias.getName());
        // history partition now projects STREAM_SEQ_COL from the base table commit-tso column
        Assertions.assertTrue(seqAlias.child() instanceof SlotReference);
        Assertions.assertEquals(Column.COMMIT_TSO_COL, ((SlotReference) seqAlias.child()).getName());

        Alias changeTypeAlias = (Alias) projects.get(1);
        Assertions.assertEquals(Column.STREAM_CHANGE_TYPE_COL, changeTypeAlias.getName());
        Assertions.assertTrue(changeTypeAlias.child() instanceof VarcharLiteral);
        Assertions.assertEquals("APPEND", ((VarcharLiteral) changeTypeAlias.child()).getValue());
    }

    @Test
    public void testVirtualColumnAliasInjection2() throws Exception {
        // show hidden columns
        String sql = "select * from test_stream.s1";
        ConnectContext ctx = createDefaultCtx();
        connectContext.getSessionVariable().feDebug = true;
        ctx.getSessionVariable().showHiddenColumns = true;
        Plan rewritePlan = PlanChecker.from(ctx)
                .analyze(sql)
                .rewrite()
                .getCascadesContext()
                .getRewritePlan();

        LogicalProject<?> project = findFirstLogicalProject(rewritePlan);
        Assertions.assertNotNull(project);
        List<NamedExpression> projects = project.getProjects();
        Assertions.assertEquals(4, projects.size());

        Assertions.assertEquals("k1", projects.get(0).getName());
        Assertions.assertEquals("k2", projects.get(1).getName());
        Alias seqAlias = (Alias) projects.get(2);
        Assertions.assertEquals(Column.STREAM_SEQ_COL, seqAlias.getName());
        // history partition now projects STREAM_SEQ_COL from the base table commit-tso column
        Assertions.assertTrue(seqAlias.child() instanceof SlotReference);
        Assertions.assertEquals(Column.COMMIT_TSO_COL, ((SlotReference) seqAlias.child()).getName());

        Alias changeTypeAlias = (Alias) projects.get(3);
        Assertions.assertEquals(Column.STREAM_CHANGE_TYPE_COL, changeTypeAlias.getName());
        Assertions.assertTrue(changeTypeAlias.child() instanceof VarcharLiteral);
        Assertions.assertEquals("APPEND", ((VarcharLiteral) changeTypeAlias.child()).getValue());
    }

    @Test
    public void testVirtualColumnAliasFilterInjection() throws Exception {
        // test filter
        PlanChecker.from(connectContext)
                .checkPlannerResult("select * from test_stream.s1 where __DORIS_STREAM_SEQUENCE_COL__ = 1");

        PlanChecker.from(connectContext)
                .checkPlannerResult("select * from test_stream.s1 where __DORIS_STREAM_CHANGE_TYPE_COL__ = \"APPEND\"");
    }

    @Test
    public void testVirtualColumnAliasAggregateInjection() throws Exception {
        // test group by
        PlanChecker.from(connectContext)
                .checkPlannerResult("select __DORIS_STREAM_SEQUENCE_COL__, count(*) from test_stream.s1 "
                        + "group by __DORIS_STREAM_SEQUENCE_COL__");
        PlanChecker.from(connectContext)
                .checkPlannerResult("select  __DORIS_STREAM_CHANGE_TYPE_COL__, count(*) from test_stream.s1 "
                        + "group by __DORIS_STREAM_CHANGE_TYPE_COL__");
    }

    @Test
    public void testPartitionSpecify() throws Exception {
        String sql = "explain select * from test_stream.s1 partition p1";
        PlanFragment fragment = getFragment(sql);
        PlanNode root = fragment.getPlanRoot();

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(root, scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());
        OlapScanNode scanNode = scanNodes.get(0);
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        Assertions.assertEquals(baseTable.getPartition("p1").getId(),
                new ArrayList<>(scanNode.getSelectedPartitionIds()).get(0));
    }

    @Test
    public void testPartitionOffsetAndScanRangeVersion() throws Exception {
        String sql = "explain select * from test_stream.s1";
        PlanFragment fragment = getFragment(sql);
        PlanNode root = fragment.getPlanRoot();

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(root, scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());
        OlapScanNode scanNode = scanNodes.get(0);

        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");

        List<Long> expectedPartitionIds = new ArrayList<>(baseTable.getPartitionIds());
        List<Long> selectedPartitionIds = new ArrayList<>(scanNode.getSelectedPartitionIds());
        Assertions.assertEquals(expectedPartitionIds.size(), selectedPartitionIds.size());
        Assertions.assertTrue(selectedPartitionIds.containsAll(expectedPartitionIds));

        // The history-partition scan now reads the base table directly; scan range version
        // is the partition visible version (the legacy stream-tso override was removed).
        Map<Long, Long> tabletIdToPartitionId = buildTabletIdToPartitionId(baseTable);

        List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(Long.MAX_VALUE);
        Assertions.assertFalse(locations.isEmpty());
        for (TScanRangeLocations loc : locations) {
            long tabletId = loc.getScanRange().getPaloScanRange().getTabletId();
            long partitionId = tabletIdToPartitionId.get(tabletId);
            String expectedVersion = String.valueOf(baseTable.getPartition(partitionId).getVisibleVersion());
            String version = loc.getScanRange().getPaloScanRange().getVersion();
            Assertions.assertEquals(expectedVersion, version);
        }
    }

    @Test
    public void testUserStreamReadsPartitionWithoutBaselineFromChangelog() throws Exception {
        // A user stream reads every partition with data after its offset from the changelog, the one without a
        // consumption baseline included: from the first retained TSO, which is what the stream retains.
        OlapTable baseTable = (OlapTable) ((Database) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("test_stream")).getTableOrMetaException("tbl_stream_unconsumed");
        Plan plan = normalizeStreamRead("select * from test_stream.s_unconsumed",
                TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis()), Optional.empty());

        Assertions.assertEquals(ImmutableSet.of(baseTable.getPartition("p1").getId(),
                baseTable.getPartition("p2").getId()), scannedPartitionIds(plan, true));
        Assertions.assertEquals(ImmutableSet.of(), scannedPartitionIds(plan, false));
    }

    @Test
    public void testIvmReadsPartitionWithoutBaselineFromBaseTable() throws Exception {
        // The same read inside an IVM refresh takes the partition without a consumption baseline from the base
        // table: none of its rows are in the MV yet, and its changelog may no longer reach back to its first row.
        // The partition with an offset is still read from the changelog.
        OlapTable baseTable = (OlapTable) ((Database) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("test_stream")).getTableOrMetaException("tbl_stream_unconsumed");
        Plan plan = normalizeStreamRead("select * from test_stream.s_unconsumed",
                TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis()),
                Optional.of(IvmRewriteContext.incremental(Mockito.mock(MTMV.class))));

        Assertions.assertEquals(ImmutableSet.of(baseTable.getPartition("p1").getId()),
                scannedPartitionIds(plan, true));
        Assertions.assertEquals(ImmutableSet.of(baseTable.getPartition("p2").getId()),
                scannedPartitionIds(plan, false));
    }

    // The partitions the plan reads from the changelog, or from the base table itself.
    private static Set<Long> scannedPartitionIds(Plan plan, boolean changelog) {
        Set<LogicalOlapScan> scans = plan.collect(node -> node instanceof LogicalOlapScan
                && (changelog ? ((LogicalOlapScan) node).getTable() instanceof OlapChangelogTableWrapper
                        : !(((LogicalOlapScan) node).getTable() instanceof OlapTableWrapper)));
        ImmutableSet.Builder<Long> partitionIds = ImmutableSet.builder();
        scans.forEach(scan -> partitionIds.addAll(scan.getSelectedPartitionIds()));
        return partitionIds.build();
    }

    private Plan normalizeStreamRead(String sql, long referenceTso, Optional<IvmRewriteContext> ivmRewriteContext) {
        PlanChecker checker = PlanChecker.from(connectContext).parse(sql);
        StatementContext statementContext = checker.getCascadesContext().getStatementContext();
        // Direct rewrite tests bypass the planner's statement reference initialization.
        statementContext.getOrRegisterChangelogReferenceTso(() -> referenceTso);
        checker.analyze();
        // Installed after the analysis, whose IVM rules would rewrite the query as an MV's: only how the stream
        // read treats its offset inside an IVM statement is under test.
        statementContext.setIvmRewriteContext(ivmRewriteContext);
        return checker.applyTopDown(new NormalizeOlapTableStreamScan()).getCascadesContext().getRewritePlan();
    }

    @Test
    public void testIncrementalScanChangeTypeProjectionIsCaseExpr() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;

        StatementScopeIdGenerator.clear();
        PlanFragment fragment = getFragment(ctx, "explain select * from test_stream.s2");
        PlanNode root = fragment.getPlanRoot();

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(root, scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());

        boolean foundIncrementalCaseExpr = false;
        for (OlapScanNode scanNode : scanNodes) {
            List<Expr> projectList = scanNode.getProjectList();
            if (projectList == null || projectList.size() < 4) {
                continue;
            }
            Expr changeTypeExpr = projectList.get(3);
            if (changeTypeExpr instanceof CaseExpr) {
                foundIncrementalCaseExpr = true;
                break;
            }
        }
        Assertions.assertTrue(foundIncrementalCaseExpr,
                "incremental stream scan should keep change type projection as CaseExpr");
    }

    @Test
    public void testIncrementalScanRangeUsesPartitionOffsetAsStartTSO() throws Exception {
        // s2 was created with show_initial_rows=false, so partitionOffset is seeded to the
        // visibleVersionTime captured at creation time. After we bumped versions in
        // runBeforeAll, the current partition.visibleVersionTime is strictly greater. The
        // scan range should advertise a STREAM read source bounded by [partitionOffset,
        // partition.visibleVersionTime).
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s2");

        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;
        StatementScopeIdGenerator.clear();
        PlanFragment fragment = getFragment(ctx, "explain select * from test_stream.s2");

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());

        TChangelogScanType expectedScanType = BaseTableStream.StreamScanType.toThrift(stream.getStreamScanType());
        Map<Long, Long> tabletIdToPartitionId = buildTabletIdToPartitionId(baseTable);

        boolean assertedAtLeastOne = false;
        for (OlapScanNode scanNode : scanNodes) {
            if (!(scanNode.getOlapTable() instanceof OlapChangelogTableWrapper)) {
                continue;
            }
            Assertions.assertTrue(((OlapChangelogTableWrapper) scanNode.getOlapTable()).isStreamScan());
            List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(Long.MAX_VALUE);
            Assertions.assertFalse(locations.isEmpty());
            for (TScanRangeLocations loc : locations) {
                TPaloScanRange range = loc.getScanRange().getPaloScanRange();
                long tabletId = range.getTabletId();
                long pid = tabletIdToPartitionId.get(tabletId);
                // BE reads [startTso, endTso), so the recorded offset is shifted to its next TSO.
                long expectedStart = TSOTimestamp.nextTso(stream.getStreamUpdate(pid).first);
                Assertions.assertEquals(expectedScanType, range.getChangelogScanType(),
                        "changelog scan type should match stream consume type");
                Assertions.assertEquals(expectedStart, range.getStartTso(),
                        "startTSO should equal stream partitionOffset (last committed changelog TSO) + 1");
                assertedAtLeastOne = true;
            }
        }
        Assertions.assertTrue(assertedAtLeastOne,
                "expected at least one incremental scan range to assert changelog TSO bounds against");
    }

    @Test
    public void testIncrementalScanStartTsoAdvancesAfterOffsetCommit() throws Exception {
        // Closed-loop validation: after the offset is advanced via unprotectedUpdateStreamUpdate,
        // a subsequent explain plan must use the new offset as the startTSO.
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s2");

        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;

        // 1st explain: capture current scan node's stream update (prev/next per partition).
        StatementScopeIdGenerator.clear();
        PlanFragment fragment1 = getFragment(ctx, "explain select * from test_stream.s2");
        List<OlapScanNode> scanNodes1 = new ArrayList<>();
        collectOlapScanNodes(fragment1.getPlanRoot(), scanNodes1);
        OlapScanNode incrementalScan1 = null;
        for (OlapScanNode scanNode : scanNodes1) {
            if (scanNode.getOlapTable() instanceof OlapChangelogTableWrapper) {
                incrementalScan1 = scanNode;
                break;
            }
        }
        Assertions.assertNotNull(incrementalScan1);
        Map<Long, PartitionUpdate> updates = new java.util.HashMap<>();
        for (Long pid : incrementalScan1.getSelectedPartitionIds()) {
            // Keep the raw, unshifted TSO points used by consumption, not the scan bounds.
            Pair<Long, Long> off = stream.getStreamUpdate(pid);
            Long nextOffset = off.second != null ? off.second : baseTable.getPartition(pid).getTso();
            updates.put(pid, new PartitionUpdate(off.first, PartitionStreamState.initial().atOffset(nextOffset)));
        }
        OlapTableStreamUpdate update = new OlapTableStreamUpdate(updates);
        Assertions.assertFalse(updates.isEmpty());

        // Commit the offsets.
        baseTable.writeLock();
        try {
            stream.unprotectedUpdateStreamUpdate(update, System.currentTimeMillis());
        } finally {
            baseTable.writeUnlock();
        }
        for (Map.Entry<Long, PartitionUpdate> entry : updates.entrySet()) {
            Assertions.assertEquals(entry.getValue().getNextState().getOffset(),
                    stream.getStreamUpdate(entry.getKey()).first,
                    "partitionOffset should be advanced to committed next TSO");
        }

        // Simulate another BE-side commit by bumping partition versions further.
        bumpPartitionsAndReplicas(baseTable, 3003L);

        // 2nd explain: new startTSO should equal the previous explain's endTSO.
        StatementScopeIdGenerator.clear();
        PlanFragment fragment2 = getFragment(ctx, "explain select * from test_stream.s2");
        List<OlapScanNode> scanNodes2 = new ArrayList<>();
        collectOlapScanNodes(fragment2.getPlanRoot(), scanNodes2);

        Map<Long, Long> tabletIdToPartitionId = buildTabletIdToPartitionId(baseTable);
        boolean assertedAtLeastOne = false;
        for (OlapScanNode scanNode : scanNodes2) {
            if (!(scanNode.getOlapTable() instanceof OlapChangelogTableWrapper)) {
                continue;
            }
            List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(Long.MAX_VALUE);
            for (TScanRangeLocations loc : locations) {
                TPaloScanRange range = loc.getScanRange().getPaloScanRange();
                long pid = tabletIdToPartitionId.get(range.getTabletId());
                // BE reads [startTso, endTso), so the stream wrapper shifts the recorded offset by +1.
                Assertions.assertEquals(TSOTimestamp.nextTso(updates.get(pid).getNextState().getOffset()), range.getStartTso(),
                        "after offset commit, new startTSO must equal the previously committed next TSO + 1");
                assertedAtLeastOne = true;
            }
        }
        Assertions.assertTrue(assertedAtLeastOne);
    }

    @Test
    public void testStreamReadModesRejectArgumentsWithoutChangingOffsets() throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        for (String streamName : new String[] {"s2", "s_dup"}) {
            OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException(streamName);
            OlapTable baseTable = stream.getBaseTableNullable();
            Map<Long, Pair<Long, Long>> offsets = new java.util.HashMap<>();
            for (Partition partition : baseTable.getPartitions()) {
                offsets.put(partition.getId(), stream.getStreamUpdate(partition.getId()));
            }
            for (String mode : new String[] {"snapshot", "reset"}) {
                for (String arguments : new String[] {"'unknown'='x'", "x", "`x`", "x,y"}) {
                    String sql = "select * from test_stream." + streamName + "@" + mode + "(" + arguments + ")";
                    AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                            () -> PlanChecker.from(connectContext).analyze(sql));
                    Assertions.assertTrue(error.getMessage().contains(mode + " does not accept parameters"),
                            sql + ": " + error.getMessage());
                    for (Partition partition : baseTable.getPartitions()) {
                        Assertions.assertEquals(offsets.get(partition.getId()),
                                stream.getStreamUpdate(partition.getId()));
                    }
                }
            }
        }
    }

    @Test
    public void testAppendOnlyStreamSnapshotCanBePlanned() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;

        assertStreamScanCanBePlanned(ctx, "explain select * from test_stream.s_dup@snapshot()");
    }

    @Test
    public void testAppendOnlyAliasedStreamSnapshotCanBePlanned() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;

        assertStreamScanCanBePlanned(ctx, "explain select s.* from test_stream.s_dup@snapshot() as s");
    }

    @Test
    public void testAppendOnlyStreamResetCanBePlanned() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;

        assertStreamScanCanBePlanned(ctx, "explain select * from test_stream.s_dup@reset()");
    }

    @Test
    public void testAppendOnlyAliasedStreamResetCanBePlanned() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;

        assertStreamScanCanBePlanned(ctx, "explain select s.* from test_stream.s_dup@reset() as s");
    }

    @Test
    public void testStreamScanWithSelectedPartitionIdsMarksPartitionPruned() {
        Plan analyzedPlan = PlanChecker.from(connectContext)
                .analyze("select * from test_stream.s2 where k1 < 100")
                .getCascadesContext()
                .getRewritePlan();

        LogicalOlapTableStreamScan streamScan = findFirstLogicalStreamScan(analyzedPlan);
        Assertions.assertNotNull(streamScan);
        Assertions.assertFalse(streamScan.isPartitionPruned());

        LogicalOlapTableStreamScan prunedScan =
                streamScan.withSelectedPartitionIds(streamScan.getSelectedPartitionIds(), false);

        Assertions.assertTrue(prunedScan.isPartitionPruned());
        Assertions.assertFalse(prunedScan.hasPartitionPredicate());
    }

    @Test
    public void testIncrementalStreamScanForcesValueColumnsNullable() throws Exception {
        // s2 is an incremental (INCREMENTAL read mode) stream over a unique-key table
        // (k1 key, k2 value). computeOutput must force non-key value columns to nullable so the
        // scan output stays consistent with the changelog after/before value columns, while key
        // columns keep their original nullability (forceNullable is skipped for keys).
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable base = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        boolean baseK1Nullable = base.getBaseSchema(false).stream()
                .filter(c -> c.getName().equals("k1"))
                .findFirst()
                .orElseThrow()
                .isAllowNull();
        boolean baseK2Nullable = base.getBaseSchema(false).stream()
                .filter(c -> c.getName().equals("k2"))
                .findFirst()
                .orElseThrow()
                .isAllowNull();
        Assertions.assertFalse(baseK2Nullable,
                "value column k2 must be NOT NULL in the catalog baseline so widening to nullable is provable");

        Plan analyzedPlan = PlanChecker.from(connectContext)
                .analyze("select * from test_stream.s2")
                .getCascadesContext()
                .getRewritePlan();

        LogicalOlapTableStreamScan streamScan = findFirstLogicalStreamScan(analyzedPlan);
        Assertions.assertNotNull(streamScan);

        Slot k1 = findSlot(streamScan, "k1");
        Slot k2 = findSlot(streamScan, "k2");
        Assertions.assertNotNull(k1, "key column k1 must be present in stream scan output");
        Assertions.assertNotNull(k2, "value column k2 must be present in stream scan output");
        Assertions.assertEquals(baseK1Nullable, k1.nullable(),
                "key column k1 must keep its original nullability (not force-nullable)");
        Assertions.assertTrue(k2.nullable(), "non-key value column k2 must be forced nullable");
    }

    @Test
    public void testResetStreamScanKeepsOriginalNullability() throws Exception {
        // s_dup@reset does a full base-table scan (RESET read mode). computeOutput must NOT force
        // value columns to nullable; the value column keeps the base table's original nullability.
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable dupBase = (OlapTable) db.getTableOrMetaException("tbl_dup_stream_base");
        boolean baseK2Nullable = dupBase.getBaseSchema(false).stream()
                .filter(c -> c.getName().equals("k2"))
                .findFirst()
                .orElseThrow()
                .isAllowNull();
        Assertions.assertFalse(baseK2Nullable,
                "value column k2 must be NOT NULL in the catalog baseline so RESET can prove it stays non-nullable");

        Plan analyzedPlan = PlanChecker.from(connectContext)
                .analyze("select * from test_stream.s_dup@reset()")
                .getCascadesContext()
                .getRewritePlan();

        LogicalOlapTableStreamScan streamScan = findFirstLogicalStreamScan(analyzedPlan);
        Assertions.assertNotNull(streamScan);

        Slot k2 = findSlot(streamScan, "k2");
        Assertions.assertNotNull(k2);
        Assertions.assertEquals(baseK2Nullable, k2.nullable(),
                "RESET scan must keep the base table's original nullability for value columns");
    }

    private static Slot findSlot(LogicalOlapTableStreamScan scan, String name) {
        for (Slot slot : scan.getOutput()) {
            if (slot.getName().equals(name)) {
                return slot;
            }
        }
        return null;
    }

    @Test
    public void testIncrTimestampRangePropagatesToScanRangeTso() throws Exception {
        // An @incr('startTimestamp'=..., 'endTimestamp'=...) query on the MOW base table goes
        // through makeUniformedTimestampRangeMap in BindRelation, which seeds a per-partition
        // (start, end) offset on the OlapChangelogTableWrapper. OlapScanNode.getScanRangeLocations then
        // stamps those offsets onto every scan range as startTso/endTso. Verify the whole chain by
        // asserting every incremental scan range carries the composed start/end TSO for its partition.
        String startTs = "2026-05-25 20:51:28";
        String endTs = "2026-05-25 21:51:28";
        // @incr is left-closed right-open [start, end): BE uses GE/LT on the composed bounds directly.
        long expectedStartTso = TSOTimestamp.composePhysicalTimestamp(OlapScanNode.parseChangeTimestamp(startTs));
        long expectedEndTso = TSOTimestamp.composePhysicalTimestamp(OlapScanNode.parseChangeTimestamp(endTs));

        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;
        StatementScopeIdGenerator.clear();
        String sql = "explain select * from test_stream.tbl_stream_base"
                + "@incr('startTimestamp' = '" + startTs + "', 'endTimestamp' = '" + endTs + "')";
        PlanFragment fragment = getFragment(ctx, sql);

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());

        boolean assertedAtLeastOne = false;
        for (OlapScanNode scanNode : scanNodes) {
            if (!(scanNode.getOlapTable() instanceof OlapChangelogTableWrapper)) {
                continue;
            }
            Assertions.assertFalse(((OlapChangelogTableWrapper) scanNode.getOlapTable()).isStreamScan());
            List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(Long.MAX_VALUE);
            Assertions.assertFalse(locations.isEmpty());
            for (TScanRangeLocations loc : locations) {
                TPaloScanRange range = loc.getScanRange().getPaloScanRange();
                Assertions.assertEquals(expectedStartTso, range.getStartTso(),
                        "startTSO should equal the composed @incr startTimestamp for every partition");
                Assertions.assertEquals(expectedEndTso, range.getEndTso(),
                        "endTSO should equal the composed @incr endTimestamp for every partition");
                assertedAtLeastOne = true;
            }
        }
        Assertions.assertTrue(assertedAtLeastOne,
                "expected at least one incremental scan range to assert TSO bounds against");
    }

    @Test
    public void testChangelogTtlCutoffPropagatesToScanRanges() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        String sql = "explain select * from test_stream.tbl_dup_stream_ttl"
                + "@incr('incrementType' = 'DETAIL')";
        long referenceTso = TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis() + 60_000);
        long expectedStartTso = TSOTimestamp.nextTso(TSOTimestamp.calculateCutoff(referenceTso, 10));

        StatementContext statementContext = MemoTestUtils.createStatementContext(ctx, sql);
        statementContext.getOrRegisterChangelogReferenceTso(() -> referenceTso);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(ctx);
        PhysicalPlan plan = planner.planWithLock(logicalPlan, PhysicalProperties.ANY);
        PlanFragment fragment = new PhysicalPlanTranslator(new PlanTranslatorContext(planner.getCascadesContext()))
                .translatePlan(plan);

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scanNodes);
        List<TPaloScanRange> ranges = scanNodes.stream()
                .filter(scan -> scan.getOlapTable() instanceof OlapChangelogTableWrapper)
                .flatMap(scan -> scan.getScanRangeLocations(Long.MAX_VALUE).stream())
                .map(location -> location.getScanRange().getPaloScanRange())
                .collect(java.util.stream.Collectors.toList());
        Assertions.assertFalse(ranges.isEmpty());
        ranges.forEach(range -> Assertions.assertEquals(expectedStartTso, range.getStartTso()));
    }

    @Test
    public void testChangelogTtlRejectsExpiredMinDeltaOffset() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        String sql = "explain select * from test_stream.tbl_dup_stream_ttl@incr("
                + "'startTimestamp' = '1971-01-01 00:00:00', 'incrementType' = 'MIN_DELTA')";
        StatementContext statementContext = MemoTestUtils.createStatementContext(ctx, sql);
        statementContext.getOrRegisterChangelogReferenceTso(
                () -> TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis()));
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(ctx);

        org.apache.doris.nereids.exceptions.AnalysisException exception = Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class,
                () -> planner.planWithLock(logicalPlan, PhysicalProperties.ANY));
        Assertions.assertTrue(exception.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
    }

    @Test
    public void testCaughtUpSnapshotWithVirtualSlotCse() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().experimentalEnableVirtualSlotForCse = true;
        PlanFragment fragment;
        try {
            fragment = getFragment(ctx, "explain select lower(payload) from s_direct@snapshot() "
                    + "where lower(payload) = cast(score as string) or lower(payload) = cast(k as string)");
        } finally {
            connectContext.setThreadLocalInfo();
        }
        List<OlapScanNode> scans = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scans);
        Assertions.assertEquals(1, scans.size());
        OlapScanNode scan = scans.get(0);
        Assertions.assertTrue(scan.getTupleDesc().getSlots().stream().anyMatch(slot -> slot.getVirtualColumn() != null));
        OlapTableWrapper baseScan = Assertions.assertInstanceOf(OlapTableWrapper.class, scan.getOlapTable());
        Assertions.assertEquals(baseScan.getOriginTable().getBaseIndexId(), scan.getSelectedIndexId());
        long partitionId = scan.getSelectedPartitionIds().iterator().next();
        Assertions.assertEquals(2L, baseScan.getPartitionVisibleVersion(partitionId).longValue());
        Assertions.assertEquals("2", scan.getScanRangeLocations(Long.MAX_VALUE).get(0)
                .getScanRange().getPaloScanRange().getVersion());
    }

    @Test
    public void testCaughtUpSnapshotPreservesInvertedIndexes() throws Exception {
        PlanFragment fragment = getFragment("explain select k from test_stream.s_direct@snapshot() "
                + "where search('payload:error')");
        List<OlapScanNode> scans = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scans);
        Assertions.assertEquals(1, scans.size());
        OlapTableWrapper table = Assertions.assertInstanceOf(OlapTableWrapper.class, scans.get(0).getOlapTable());
        Assertions.assertNotNull(table.getInvertedIndex(table.getColumn("payload"), null));
        Assertions.assertTrue(OlapChangelogTableWrapper.forStream(table.getOriginTable(), Map.of())
                .getIndexes().isEmpty());
    }

    @Test
    public void testCaughtUpSnapshotPreservesIndexCount() throws Exception {
        for (String source : List.of("snapshot_direct", "s_direct@snapshot()")) {
            PlanFragment fragment = getFragment("explain select count(*) from test_stream." + source
                    + " where payload match 'error'");
            List<OlapScanNode> scans = new ArrayList<>();
            collectOlapScanNodes(fragment.getPlanRoot(), scans);
            Assertions.assertEquals(1, scans.size());
            Assertions.assertEquals(TPushAggOp.COUNT_ON_INDEX, scans.get(0).getPushDownAggNoGroupingOp(), source);
        }
    }

    @Test
    public void testSnapshotTopNFetchesDefaultsFromColumnStore() throws Exception {
        createTable("create table test_stream.snapshot_row_store (k int, score int, plain varchar(32), "
                + "payload varchar(32) null default 'new', blank varchar(32) null default '') "
                + "duplicate key(k) distributed by hash(k) buckets 1 properties('replication_num'='1', "
                + "'store_row_column'='true', 'light_schema_change'='true', 'changelog.enable'='true')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream")
                .getTableOrMetaException("snapshot_row_store");
        bumpPartitionsAndReplicas(table, 2L);
        createStreamForSnapshotTest("s_row_store", table);
        for (String column : List.of("plain", "payload", "blank")) {
            PlanFragment fragment = getFragment("explain select " + column
                    + " from test_stream.s_row_store@snapshot() order by score limit 1");
            List<MaterializationNode> nodes = new ArrayList<>();
            fragment.getPlanRoot().collect(MaterializationNode.class, nodes);
            Assertions.assertEquals(1, nodes.size(), column);
            TMaterializationNode fetch = nodes.get(0).treeToThrift().getNodes().get(0).getMaterializationNode();
            Assertions.assertEquals(List.of(column.equals("plain")), fetch.getFetchRowStores(), column);
        }
    }

    @Test
    public void testCaughtUpSnapshotKeepsTopNLazyMaterialization() throws Exception {
        for (String table : List.of("snapshot_direct", "s_direct@snapshot()")) {
            PlanFragment fragment = getFragment("explain select payload from test_stream." + table
                    + " order by score limit 1");
            List<MaterializationNode> nodes = new ArrayList<>();
            fragment.getPlanRoot().collect(MaterializationNode.class, nodes);
            Assertions.assertEquals(1, nodes.size(), table);
        }
    }

    @Test
    public void testCloudHistoryTopNFetchesPublishedSequence() throws Exception {
        createTable("create table test_stream.history_row_store (k int, score int, payload string) unique key(k)"
                + " distributed by hash(k) buckets 1 properties('replication_num'='1', 'store_row_column'='true',"
                + " 'enable_unique_key_merge_on_write'='true', 'changelog.enable'='true')");
        OlapTable base = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream")
                .getTableOrMetaException("history_row_store");
        bumpPartitionsAndReplicas(base, 2);
        createTable("create stream test_stream.s_initial_row_store on table test_stream.history_row_store"
                + " properties('type'='append_only', 'show_initial_rows'='true')");
        List<String> projections = List.of("payload", Column.STREAM_SEQ_COL, Column.STREAM_SEQ_COL + " as seq, payload");
        for (String projection : projections) {
            PlanChecker checker = PlanChecker.from(connectContext).analyze("select " + projection
                    + " from test_stream.s_initial_row_store order by score limit 1");
            LogicalOlapTableStreamScan stream =
                    findFirstLogicalStreamScan(checker.getCascadesContext().getRewritePlan());
            long partitionId = stream.getSelectedPartitionIds().get(0);
            // Use the read state returned by MS for a first read of a populated partition.
            Cloud.TableStreamPartitionReadStatePB state = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                    .setPartitionId(partitionId)
                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING)
                    .setVisibleVersion(2).setOffsetTso(100).setEndTso(100).build();
            stream.getTable().installCloudReadStates(Map.of(partitionId, state));
            checker.rewrite().implement();
            PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext()).process(checker.getPhysicalPlan());
            PlanFragment fragment = new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext()))
                    .translatePlan(plan);
            List<MaterializationNode> nodes = new ArrayList<>();
            fragment.getPlanRoot().collect(MaterializationNode.class, nodes);
            Assertions.assertEquals(1, nodes.size(), projection);
            TMaterializationNode fetch = nodes.get(0).treeToThrift().getNodes().get(0).getMaterializationNode();
            List<String> fetchedColumns = fetch.getColumnDescsLists().get(0).stream()
                    .map(TColumn::getColumnName).collect(java.util.stream.Collectors.toList());
            boolean payloadOnly = projection.equals("payload");
            Assertions.assertEquals(!payloadOnly, fetchedColumns.contains(Column.COMMIT_TSO_COL), projection);
            Assertions.assertEquals(List.of(payloadOnly), fetch.getFetchRowStores(), projection);
        }
    }

    @Test
    public void testSnapshotChecksHistoryOnlyForRebuiltPartitions() throws Exception {
        createTable("create table test_stream.snapshot_no_history (k int, v int) unique key(k) "
                + "partition by range(k) (partition p1 values less than (10), partition p2 values less than (20)) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', "
                + "'enable_unique_key_merge_on_write'='true', 'changelog.enable'='true', "
                + "'changelog.need_historical_value'='false')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream")
                .getTableOrMetaException("snapshot_no_history");
        bumpPartitionsAndReplicas(table, 2L);
        createStreamForSnapshotTest("s_no_history", table);
        Partition p2 = table.getPartition("p2");
        p2.setVisibleVersionAndTime(3, System.currentTimeMillis(), p2.getTso() + 1);

        long reference = TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis());
        Plan caughtUp = normalizeStreamRead("select k from test_stream.s_no_history@snapshot() partition (p1)",
                reference, Optional.empty());
        Assertions.assertFalse(caughtUp.anyMatch(node -> node instanceof LogicalOlapScan
                && ((LogicalOlapScan) node).getTable() instanceof OlapChangelogTableWrapper));
        Exception ex = Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                () -> normalizeStreamRead("select k from test_stream.s_no_history@snapshot() partition (p2)",
                        reference, Optional.empty()));
        Assertions.assertTrue(ex.getMessage().contains("changelog.need_historical_value=true"));
    }

    @Test
    public void testSnapshotOffsetAtInclusiveExpirationBoundary() throws Exception {
        createTable("create table test_stream.snapshot_ttl (k int, v int) unique key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', "
                + "'enable_unique_key_merge_on_write'='true', 'changelog.enable'='true', "
                + "'changelog.need_historical_value'='true', 'changelog.ttl_seconds'='10')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream")
                .getTableOrMetaException("snapshot_ttl");
        Partition partition = table.getPartitions().iterator().next();
        long now = System.currentTimeMillis();
        long reference = TSOTimestamp.composePhysicalTimestamp(now);
        long cutoff = TSOTimestamp.calculateCutoff(reference, 10);
        partition.setVisibleVersionAndTime(2, now, cutoff - 1);
        createStreamForSnapshotTest("s_expired", table);
        partition.setVisibleVersionAndTime(3, now, cutoff);
        createStreamForSnapshotTest("s_retained", table);
        partition.setVisibleVersionAndTime(4, now, cutoff + 1);

        Exception ex = Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                () -> normalizeStreamRead("select k from test_stream.s_expired@snapshot()", reference,
                        Optional.empty()));
        Assertions.assertTrue(ex.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
        Plan retained = normalizeStreamRead("select k from test_stream.s_retained@snapshot()", reference,
                Optional.empty());
        LogicalOlapScan undo = (LogicalOlapScan) retained.collect(node -> node instanceof LogicalOlapScan
                && ((LogicalOlapScan) node).getTable() instanceof OlapChangelogTableWrapper).iterator().next();
        OlapChangelogTableWrapper wrapper = (OlapChangelogTableWrapper) undo.getTable();
        Assertions.assertEquals(cutoff + 1, wrapper.getPartitionOffset(partition.getId()).first.longValue());
        Assertions.assertEquals(cutoff + 2, wrapper.getPartitionOffset(partition.getId()).second.longValue());
    }

    private void createStreamForSnapshotTest(String name, OlapTable table) throws Exception {
        createTable("create stream test_stream." + name + " on table test_stream." + table.getName()
                + " properties('type'='append_only', 'show_initial_rows'='false')");
    }

    @Test
    public void testChangelogTtlClipsExpiredAppendOnlyStreamOffset() {
        // A user stream on a duplicate-key table is read APPEND_ONLY: its expired offset is clipped to the first
        // retained TSO, and the read goes on from there.
        long referenceTso = TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis());
        long firstRetainedTso = TSOTimestamp.nextTso(TSOTimestamp.calculateCutoff(referenceTso, 10));
        Plan plan = normalizeStreamRead("select * from test_stream.s_dup_ttl", referenceTso, Optional.empty());

        Set<LogicalOlapScan> changelogScans = plan.collect(node -> node instanceof LogicalOlapScan
                && ((LogicalOlapScan) node).getTable() instanceof OlapChangelogTableWrapper);
        Assertions.assertEquals(1, changelogScans.size());
        OlapChangelogTableWrapper wrapper = (OlapChangelogTableWrapper) changelogScans.iterator().next().getTable();
        Assertions.assertFalse(wrapper.getPartitionIds().isEmpty());
        for (Long partitionId : wrapper.getPartitionIds()) {
            Assertions.assertEquals(firstRetainedTso, wrapper.getPartitionOffset(partitionId).first);
        }
    }

    @Test
    public void testChangelogTtlRejectsExpiredAppendOnlyStreamOffsetForIvm() {
        // The same read inside an IVM refresh is rejected: clipped, it would leave out the rows written between
        // the offset and the cutoff while the refresh succeeds.
        long referenceTso = TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis());
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> normalizeStreamRead("select * from test_stream.s_dup_ttl", referenceTso,
                        Optional.of(IvmRewriteContext.incremental(Mockito.mock(MTMV.class)))));
        Assertions.assertTrue(exception.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED),
                exception.getMessage());
    }

    @Test
    public void testRecordPlanForMvPreRewriteNormalizesStreamScanInsideCte() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;
        ctx.getSessionVariable().enableMaterializedViewRewrite = true;

        String sql = "explain with cte as ("
                + "select k1, __DORIS_STREAM_CHANGE_TYPE_COL__ as change_type from test_stream.s2"
                + ") "
                + "select t1.k1 "
                + "from (select k1, change_type from cte where change_type in ('APPEND', 'UPDATE_AFTER')) t1 "
                + "join (select k1, change_type from cte where change_type in ('DELETE', 'UPDATE_BEFORE')) t2 "
                + "on t1.k1 = t2.k1";

        StatementScopeIdGenerator.clear();
        StatementContext statementContext = MemoTestUtils.createStatementContext(ctx, sql);
        statementContext.setForceRecordTmpPlan(true);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(ctx);
        planner.planWithLock(logicalPlan, PhysicalProperties.ANY);

        List<Plan> tmpPlans = planner.getCascadesContext().getStatementContext().getTmpPlanForMvRewrite();
        Assertions.assertFalse(tmpPlans.isEmpty());
        for (Plan tmpPlan : tmpPlans) {
            Assertions.assertFalse(containsLogicalStreamScan(tmpPlan),
                    "tmp plan for mv pre rewrite should have normalized stream scans inside cte children");
        }
    }

    @Test
    public void testDupTimeTravelIncludesExactTimestamp() {
        assertTimeTravelBoundary("tbl_dup_stream_base", "time as of '0'", 1L, false);
        String timestamp = TimeUtils.longToTimeString(1700000000000L);
        // (1700000000000 ms, logical 0) is inclusive; logical 1 is the exclusive upper bound.
        assertTimeTravelBoundary("tbl_dup_stream_base", "time as of '" + timestamp + "'",
                445644800000000001L, false);
    }

    @Test
    public void testMowTimeTravelIncludesExactTimestamp() {
        assertTimeTravelBoundary("tbl_stream_base", "time as of '0'", 1L, true);
        String timestamp = TimeUtils.longToTimeString(1700000000000L);
        assertTimeTravelBoundary("tbl_stream_base", "time as of '" + timestamp + "'",
                445644800000000001L, true);
    }

    private void assertTimeTravelBoundary(String table, String snapshot, long exclusiveBound, boolean mow) {
        Plan plan = analyzeTimeTravel("select * from test_stream." + table + " for " + snapshot)
                .getCascadesContext().getRewritePlan();
        Set<LogicalFilter<?>> filters = plan.collect(node -> node instanceof LogicalFilter);
        List<Expression> commitPredicates = new ArrayList<>();
        for (LogicalFilter<?> filter : filters) {
            for (Expression conjunct : filter.getConjuncts()) {
                if (conjunct instanceof LessThan && conjunct.child(0) instanceof SlotReference
                        && ((SlotReference) conjunct.child(0)).getName().equals(Column.COMMIT_TSO_COL)) {
                    commitPredicates.add(conjunct);
                }
            }
        }
        Assertions.assertEquals(1, commitPredicates.size());
        Assertions.assertEquals(new BigIntLiteral(exclusiveBound), commitPredicates.get(0).child(1));

        Set<LogicalOlapScan> changelogScans = plan.collect(node -> node instanceof LogicalOlapScan
                && ((LogicalOlapScan) node).getTable() instanceof OlapChangelogTableWrapper);
        Assertions.assertEquals(mow ? 1 : 0, changelogScans.size());
        for (LogicalOlapScan scan : changelogScans) {
            OlapChangelogTableWrapper wrapper = (OlapChangelogTableWrapper) scan.getTable();
            Assertions.assertFalse(wrapper.isStreamScan());
            Assertions.assertFalse(wrapper.getPartitionIds().isEmpty());
            for (Long partitionId : wrapper.getPartitionIds()) {
                Assertions.assertEquals(Pair.of(exclusiveBound, null), wrapper.getPartitionOffset(partitionId));
            }
        }
    }

    @Test
    public void testMowTimeTravelBranchProjectionPreservesQualifier() {
        Plan plan = analyzeTimeTravel("select * from test_stream.tbl_stream_base for version as of 1001")
                .getCascadesContext().getRewritePlan();
        Set<LogicalUnion> unions = plan.collect(node -> node instanceof LogicalUnion);
        Assertions.assertEquals(1, unions.size());

        List<String> expectedQualifier = java.util.Arrays.asList(
                "internal", "test_stream", "tbl_stream_base");
        LogicalUnion union = unions.iterator().next();
        Assertions.assertEquals(2, union.children().size());
        for (Plan branch : union.children()) {
            Assertions.assertInstanceOf(LogicalProject.class, branch);
            LogicalProject<?> projection = (LogicalProject<?>) branch;
            Assertions.assertFalse(projection.getProjects().isEmpty());
            for (NamedExpression output : projection.getProjects()) {
                Assertions.assertEquals(expectedQualifier, output.getQualifier(),
                        "MOW time-travel branch aliases must keep the scan qualifier");
            }
        }
    }

    @Test
    public void testMowTimeTravelQualifiedColumnCanBind() {
        // MOW time-travel goes through a union whose outputs are rebuilt with empty qualifiers.
        // The union must be wrapped in a subquery alias so qualified columns still bind.
        Assertions.assertDoesNotThrow(() -> analyzeTimeTravel("select tbl_stream_base.k1, tbl_stream_base.k2 "
                        + "from test_stream.tbl_stream_base for version as of 1001"));
    }

    @Test
    public void testMowTimeTravelQualifiedStarCanBind() {
        Assertions.assertDoesNotThrow(() -> analyzeTimeTravel("select tbl_stream_base.* "
                        + "from test_stream.tbl_stream_base for version as of 1001"));
    }

    private PlanChecker analyzeTimeTravel(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext).parse(sql);
        // Direct analyzer tests bypass the planner's statement reference initialization.
        checker.getCascadesContext().getStatementContext().getOrRegisterChangelogReferenceTso(
                () -> TSOTimestamp.composePhysicalTimestamp(1700000000001L));
        return checker.analyze();
    }

    @Test
    public void testDupTimeTravelQualifiedColumnCanBind() {
        // Dup path keeps the original scan slots (filter over scan), qualified refs already work.
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext)
                .analyze("select tbl_dup_stream_base.k1, tbl_dup_stream_base.* "
                        + "from test_stream.tbl_dup_stream_base for version as of 1001"));
    }

    private Map<Long, Long> buildTabletIdToPartitionId(OlapTable baseTable) {
        Map<Long, Long> tabletIdToPartitionId = new java.util.HashMap<>();
        for (Partition partition : baseTable.getPartitions()) {
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
                for (Tablet tablet : index.getTablets()) {
                    tabletIdToPartitionId.put(tablet.getId(), partition.getId());
                }
            }
        }
        return tabletIdToPartitionId;
    }

    private void collectOlapScanNodes(PlanNode node, List<OlapScanNode> result) {
        if (node instanceof OlapScanNode) {
            result.add((OlapScanNode) node);
        }
        for (PlanNode child : node.getChildren()) {
            collectOlapScanNodes(child, result);
        }
    }

    private LogicalProject<?> findFirstLogicalProject(Plan plan) {
        if (plan instanceof LogicalProject) {
            return (LogicalProject<?>) plan;
        }
        for (Plan child : plan.children()) {
            LogicalProject<?> found = findFirstLogicalProject(child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private LogicalOlapTableStreamScan findFirstLogicalStreamScan(Plan plan) {
        if (plan instanceof LogicalOlapTableStreamScan) {
            return (LogicalOlapTableStreamScan) plan;
        }
        for (Plan child : plan.children()) {
            LogicalOlapTableStreamScan found = findFirstLogicalStreamScan(child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private boolean containsLogicalStreamScan(Plan plan) {
        if (plan instanceof LogicalOlapTableStreamScan) {
            return true;
        }
        for (Plan child : plan.children()) {
            if (containsLogicalStreamScan(child)) {
                return true;
            }
        }
        return false;
    }

    private void assertStreamScanCanBePlanned(ConnectContext ctx, String sql) {
        PlanFragment fragment = Assertions.assertDoesNotThrow(() -> getFragment(ctx, sql));

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());
    }

    private PlanFragment getFragment(String sql) throws Exception {
        return getFragment(connectContext, sql);
    }

    private PlanFragment getFragment(ConnectContext ctx, String sql) throws Exception {
        StatementScopeIdGenerator.clear();
        StatementContext statementContext = MemoTestUtils.createStatementContext(ctx, sql);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(ctx);
        PhysicalPlan plan = planner.planWithLock(logicalPlan, PhysicalProperties.ANY);
        return new PhysicalPlanTranslator(new PlanTranslatorContext(planner.getCascadesContext()))
                .translatePlan(plan);
    }
}
