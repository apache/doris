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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.analysis.ResourceTypeEnum;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.MTMVRefreshHints;
import org.apache.doris.mtmv.ivm.IvmIncrRefreshManager;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.SelectHint;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo.RefreshMode;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.util.SqlLiteralUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Tests for REFRESH MATERIALIZED VIEW command parsing with INCREMENTAL/PARTITIONS modes.
 */
public class RefreshMTMVCommandTest {

    private static final String DECLARED_CG = "cg_declared";
    // Listed first in enterCloudMode, so it is the group admin resolves to when nothing is bound.
    private static final String ADMIN_CG = "cg_of_admin";
    private static final String SESSION_CG = "cg_of_session";

    private final NereidsParser parser = new NereidsParser();

    private String originalDeployMode;
    private String originalCloudUniqueId;
    private SystemInfoService originalSystemInfo;
    private AccessControllerManager originalAccessManager;

    @BeforeEach
    public void setUp() {
        originalDeployMode = Config.deploy_mode;
        originalCloudUniqueId = Config.cloud_unique_id;
        originalSystemInfo = Env.getCurrentSystemInfo();
        originalAccessManager = Env.getCurrentEnv().getAccessManager();
    }

    @AfterEach
    public void tearDown() {
        Config.deploy_mode = originalDeployMode;
        Config.cloud_unique_id = originalCloudUniqueId;
        Deencapsulation.setField(Env.getCurrentEnv(), "systemInfo", originalSystemInfo);
        Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", originalAccessManager);
        // the dry run and EXPLAIN contexts install themselves as the thread-local context
        ConnectContext.remove();
    }

    private RefreshMTMVInfo extractRefreshInfo(String sql) throws Exception {
        StatementBase statementBase = parser.parseSQL(sql).get(0);
        Assertions.assertTrue(statementBase instanceof LogicalPlanAdapter,
                "Parsed statement should be LogicalPlanAdapter");
        LogicalPlan plan = ((LogicalPlanAdapter) statementBase).getLogicalPlan();
        Assertions.assertTrue(plan instanceof RefreshMTMVCommand,
                "Parsed plan should be RefreshMTMVCommand");
        Field field = RefreshMTMVCommand.class.getDeclaredField("refreshMTMVInfo");
        field.setAccessible(true);
        return (RefreshMTMVInfo) field.get(plan);
    }

    private void assertParseFails(String sql) {
        try {
            parser.parseSQL(sql);
            Assertions.fail("Expected Exception");
        } catch (Exception e) {
            // expected
        }
    }

    // TC-8-1: REFRESH MV ... INCREMENTAL can be parsed
    @Test
    public void testParseRefreshIncremental() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        Assertions.assertEquals(RefreshMode.INCREMENTAL, info.getRefreshMode());
        Assertions.assertTrue(info.getPartitions().isEmpty());
    }

    // TC-8-2: REFRESH MV ... AUTO still parseable
    @Test
    public void testParseRefreshAuto() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 AUTO");
        Assertions.assertEquals(RefreshMode.AUTO, info.getRefreshMode());
    }

    // TC-8-3: REFRESH MV ... COMPLETE still parseable
    @Test
    public void testParseRefreshComplete() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 COMPLETE");
        Assertions.assertEquals(RefreshMode.COMPLETE, info.getRefreshMode());
        Assertions.assertTrue(info.isComplete());
    }

    // TC-8-4: REFRESH MV ... PARTITIONS parsed as new refresh mode
    @Test
    public void testParseRefreshPartitionsMode() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 PARTITIONS");
        Assertions.assertEquals(RefreshMode.PARTITIONS, info.getRefreshMode());
        Assertions.assertTrue(info.getPartitions().isEmpty());
    }

    // TC-8-extra: REFRESH MV without mode should be rejected (syntax error)
    @Test
    public void testParseRefreshWithoutModeFails() throws Exception {
        assertParseFails("REFRESH MATERIALIZED VIEW db1.mv1");
    }

    // TC-8-extra: REFRESH MV with old-style partitionSpec still works
    @Test
    public void testParseRefreshWithPartitionSpec() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo(
                "REFRESH MATERIALIZED VIEW db1.mv1 PARTITIONS (p1, p2)");
        Assertions.assertEquals(RefreshMode.PARTITIONS, info.getRefreshMode());
        Assertions.assertEquals(2, info.getPartitions().size());
        Assertions.assertFalse(info.allowFallback());
    }

    @Test
    public void testParseRefreshWithFallback() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo(
                "REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL FALLBACK");
        Assertions.assertEquals(RefreshMode.INCREMENTAL, info.getRefreshMode());
        Assertions.assertTrue(info.allowFallback());
    }

    @Test
    public void testParseRefreshPartitionsFallback() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo(
                "REFRESH MATERIALIZED VIEW db1.mv1 PARTITIONS FALLBACK");
        Assertions.assertEquals(RefreshMode.PARTITIONS, info.getRefreshMode());
        Assertions.assertTrue(info.allowFallback());
    }

    @Test
    public void testParseRefreshCompleteFallback() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo(
                "REFRESH MATERIALIZED VIEW db1.mv1 COMPLETE FALLBACK");
        Assertions.assertEquals(RefreshMode.COMPLETE, info.getRefreshMode());
        Assertions.assertTrue(info.allowFallback());
    }

    @Test
    public void testParsePartitionSpecFallbackFails() {
        assertParseFails("REFRESH MATERIALIZED VIEW db1.mv1 PARTITIONS (p1) FALLBACK");
    }

    // TC-8-extra: isComplete() backward compat — only true for COMPLETE mode
    @Test
    public void testIsCompleteBackwardCompat() throws Exception {
        RefreshMTMVInfo completeInfo = extractRefreshInfo(
                "REFRESH MATERIALIZED VIEW db1.mv1 COMPLETE");
        Assertions.assertTrue(completeInfo.isComplete());

        RefreshMTMVInfo incrementalInfo = extractRefreshInfo(
                "REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        Assertions.assertFalse(incrementalInfo.isComplete());

        RefreshMTMVInfo autoInfo = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 AUTO");
        Assertions.assertFalse(autoInfo.isComplete());
    }

    @Test
    public void testDryRunStatementContextCarriesExcludedTriggerTables() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        TestRefreshMTMVCommand command = new TestRefreshMTMVCommand(info, true);
        MTMV mtmv = Mockito.mock(MTMV.class);
        Set<TableNameInfo> excluded = Collections.singleton(new TableNameInfo("internal", "db", "dup_t"));
        Mockito.when(mtmv.getQuerySql()).thenReturn("SELECT 1 AS k1");
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(excluded);

        StatementContext stmtCtx = command.createDryRunStatementContext(mtmv, new ConnectContext());

        Assertions.assertEquals(excluded, stmtCtx.getExcludedTriggerTables());
    }

    @Test
    public void testIncrementalDryRunParsesSetVarWithItsStatementContext() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        TestRefreshMTMVCommand command = new TestRefreshMTMVCommand(info, true);
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getQuerySql()).thenReturn("SELECT /*+ SET_VAR(query_timeout=10) */ 1 AS k1");
        ConnectContext internalCtx = new ConnectContext();
        internalCtx.setThreadLocalInfo();
        try {
            StatementContext stmtCtx = command.createDryRunStatementContext(mtmv, internalCtx);
            new IvmIncrRefreshManager().buildQueryPlan(mtmv);
            Assertions.assertSame(stmtCtx, internalCtx.getStatementContext());
            Assertions.assertEquals(10, internalCtx.getSessionVariable().getQueryTimeoutS());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testIncrementalExplainCarriesExcludedTriggerTables() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        IvmIncrRefreshManager manager = new IvmIncrRefreshManager() {
            @Override
            public InsertIntoTableCommand buildInsertCommand(MTMV mtmv) {
                return Mockito.mock(InsertIntoTableCommand.class);
            }
        };
        TestRefreshMTMVCommand command = new TestRefreshMTMVCommand(info, manager);
        MTMV mtmv = Mockito.mock(MTMV.class);
        Set<TableNameInfo> excluded = Collections.singleton(new TableNameInfo("internal", "db", "dup_t"));
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(excluded);
        StatementContext stmtCtx = new StatementContext(new ConnectContext(), null);

        command.createRefreshCommand(mtmv, stmtCtx);

        Assertions.assertEquals(excluded, stmtCtx.getExcludedTriggerTables());
    }

    @Test
    public void testDryRunAndExplainPreAllocateSequencePrefixOnlyWhenNeeded() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        IvmIncrRefreshManager manager = new IvmIncrRefreshManager() {
            @Override
            public InsertIntoTableCommand buildInsertCommand(MTMV mtmv) {
                return Mockito.mock(InsertIntoTableCommand.class);
            }
        };

        // 1. Dry-run allocates once for unique-key IVM and skips append-only DUP IVM.
        TestRefreshMTMVCommand dryRunCmd = new TestRefreshMTMVCommand(info, true);
        MTMV uniqDryRunMv = Mockito.mock(MTMV.class);
        Mockito.when(uniqDryRunMv.getQuerySql()).thenReturn("SELECT 1 AS k1");
        Mockito.when(uniqDryRunMv.isIvmUniqueKeysTable()).thenReturn(true);
        Mockito.when(uniqDryRunMv.getNextSequencePrefix()).thenReturn(31L);
        StatementContext dryRunUniqCtx = dryRunCmd.createDryRunStatementContext(uniqDryRunMv, new ConnectContext());
        Mockito.verify(uniqDryRunMv, Mockito.times(1)).getNextSequencePrefix();
        Assertions.assertEquals(31L,
                dryRunUniqCtx.getIvmRewriteContext().orElseThrow().getSequencePrefix().getAsLong());

        MTMV dupDryRunMv = Mockito.mock(MTMV.class);
        Mockito.when(dupDryRunMv.getQuerySql()).thenReturn("SELECT 1 AS k1");
        Mockito.when(dupDryRunMv.isIvmUniqueKeysTable()).thenReturn(false);
        StatementContext dryRunDupCtx = dryRunCmd.createDryRunStatementContext(dupDryRunMv, new ConnectContext());
        Mockito.verify(dupDryRunMv, Mockito.never()).getNextSequencePrefix();
        Assertions.assertTrue(dryRunDupCtx.getIvmRewriteContext().orElseThrow().getSequencePrefix().isEmpty());

        // 2. EXPLAIN REFRESH INCREMENTAL allocates once for analyzed levels on unique-key IVM,
        // skips PARSED_PLAN, and skips append-only DUP IVM.
        TestRefreshMTMVCommand explainCmd = new TestRefreshMTMVCommand(info, manager);
        MTMV uniqExplainMv = Mockito.mock(MTMV.class);
        Mockito.when(uniqExplainMv.isIvm()).thenReturn(true);
        Mockito.when(uniqExplainMv.isIvmUniqueKeysTable()).thenReturn(true);
        Mockito.when(uniqExplainMv.getNextSequencePrefix()).thenReturn(47L);

        StatementContext normalExplainCtx = new StatementContext(new ConnectContext(), null);
        normalExplainCtx.setExplainLevel(ExplainLevel.NORMAL);
        explainCmd.createRefreshCommand(uniqExplainMv, normalExplainCtx);
        Mockito.verify(uniqExplainMv, Mockito.times(1)).getNextSequencePrefix();
        Assertions.assertEquals(47L,
                normalExplainCtx.getIvmRewriteContext().orElseThrow().getSequencePrefix().getAsLong());

        StatementContext parsedExplainCtx = new StatementContext(new ConnectContext(), null);
        parsedExplainCtx.setExplainLevel(ExplainLevel.PARSED_PLAN);
        explainCmd.createRefreshCommand(uniqExplainMv, parsedExplainCtx);
        Mockito.verify(uniqExplainMv, Mockito.times(1)).getNextSequencePrefix();
        Assertions.assertTrue(parsedExplainCtx.getIvmRewriteContext().orElseThrow().getSequencePrefix().isEmpty());

        MTMV dupExplainMv = Mockito.mock(MTMV.class);
        Mockito.when(dupExplainMv.isIvm()).thenReturn(true);
        Mockito.when(dupExplainMv.isIvmUniqueKeysTable()).thenReturn(false);
        StatementContext dupExplainCtx = new StatementContext(new ConnectContext(), null);
        dupExplainCtx.setExplainLevel(ExplainLevel.NORMAL);
        explainCmd.createRefreshCommand(dupExplainMv, dupExplainCtx);
        Mockito.verify(dupExplainMv, Mockito.never()).getNextSequencePrefix();
        Assertions.assertTrue(dupExplainCtx.getIvmRewriteContext().orElseThrow().getSequencePrefix().isEmpty());
    }

    // ---- the compute group the dry run and EXPLAIN REFRESH contexts run in ----

    // Cloud mode with these compute groups, on all of which admin, the identity of both contexts,
    // holds USAGE.
    private void enterCloudMode(List<String> existingComputeGroups) {
        Config.deploy_mode = "cloud";
        Config.cloud_unique_id = "";
        CloudSystemInfoService systemInfo = Mockito.mock(CloudSystemInfoService.class);
        Mockito.when(systemInfo.getCloudClusterNames()).thenReturn(existingComputeGroups);
        Deencapsulation.setField(Env.getCurrentEnv(), "systemInfo", systemInfo);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(accessManager.checkCloudPriv(Mockito.any(UserIdentity.class), Mockito.anyString(),
                Mockito.any(PrivPredicate.class), Mockito.any(ResourceTypeEnum.class))).thenReturn(true);
        Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", accessManager);
    }

    // The session that issues the statement, in this compute group as after `USE @<group>`; null for a
    // session that has not chosen one.
    private void enterSession(String computeGroup) {
        ConnectContext session = new ConnectContext();
        if (computeGroup != null) {
            session.setCloudCluster(computeGroup);
        }
        session.setThreadLocalInfo();
    }

    private MTMV newMtmvDeclaring(String declaredComputeGroup) {
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getComputeGroup()).thenReturn(Optional.ofNullable(declaredComputeGroup));
        return mtmv;
    }

    private TestRefreshMTMVCommand newIncrementalCommand(boolean dryRun) throws Exception {
        return new TestRefreshMTMVCommand(extractRefreshInfo("REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL"), dryRun);
    }

    // The dry run plans and executes its delta query, and NereidsCoordinator looks the MV's workload
    // group up, in the compute group of this context. It must be the group the MV declares, where
    // every refresh of the MV runs, not the one admin resolves to.
    @Test
    public void testDryRunContextBindsDeclaredComputeGroup() throws Exception {
        enterCloudMode(Lists.newArrayList("cg_of_admin", DECLARED_CG));

        ConnectContext internalCtx = newIncrementalCommand(true).createDryRunConnectContext(
                newMtmvDeclaring(DECLARED_CG));

        Assertions.assertEquals(DECLARED_CG, internalCtx.getSessionVariable().getCloudCluster());
    }

    // The declared group can be dropped while the MV exists. Like a real refresh, the dry run then
    // fails with that reason instead of running the delta in another group.
    @Test
    public void testDryRunRejectsDroppedDeclaredComputeGroup() throws Exception {
        enterCloudMode(Lists.newArrayList("cg_of_admin"));
        TestRefreshMTMVCommand command = newIncrementalCommand(true);

        UserException e = Assertions.assertThrows(UserException.class,
                () -> command.createDryRunConnectContext(newMtmvDeclaring(DECLARED_CG)));

        Assertions.assertTrue(e.getMessage().contains("Compute group '" + DECLARED_CG + "' not found."),
                e.getMessage());
    }

    // EXPLAIN REFRESH only plans, but planning assigns backends, so it plans in the declared group too.
    @Test
    public void testExplainContextBindsDeclaredComputeGroup() throws Exception {
        enterCloudMode(Lists.newArrayList("cg_of_admin", DECLARED_CG));

        ConnectContext explainCtx = newIncrementalCommand(false).createExplainConnectContext(
                newMtmvDeclaring(DECLARED_CG));

        Assertions.assertEquals(DECLARED_CG, explainCtx.getSessionVariable().getCloudCluster());
    }

    // A manual REFRESH of an MV that declares no compute group runs in the group of the session that
    // issues it (MTMVJobManager#refreshMTMV), so its dry run runs there too. Unbound, the internal
    // context resolves a group the way admin, its identity, does: the first group admin may use.
    @Test
    public void testDryRunWithoutDeclarationRunsInSessionComputeGroup() throws Exception {
        enterCloudMode(Lists.newArrayList(ADMIN_CG, SESSION_CG));
        enterSession(SESSION_CG);

        ConnectContext internalCtx = newIncrementalCommand(true).createDryRunConnectContext(
                newMtmvDeclaring(null));

        Assertions.assertEquals(SESSION_CG, internalCtx.getCloudCluster(false));
    }

    // EXPLAIN REFRESH plans, and picks backends, in the group a manual REFRESH from this session runs in.
    @Test
    public void testExplainWithoutDeclarationPlansInSessionComputeGroup() throws Exception {
        enterCloudMode(Lists.newArrayList(ADMIN_CG, SESSION_CG));
        enterSession(SESSION_CG);

        ConnectContext explainCtx = newIncrementalCommand(false).createExplainConnectContext(
                newMtmvDeclaring(null));

        Assertions.assertEquals(SESSION_CG, explainCtx.getCloudCluster(false));
    }

    // Like a refresh (MTMVTask), the dry run re-checks only a declared group: the group it borrows from
    // the session is not one the MV chose, so it is bound as it is, even after it is gone.
    @Test
    public void testDryRunRechecksOnlyTheDeclaredComputeGroup() throws Exception {
        enterCloudMode(Lists.newArrayList(ADMIN_CG));
        enterSession("cg_dropped_from_session");

        ConnectContext internalCtx = newIncrementalCommand(true).createDryRunConnectContext(
                newMtmvDeclaring(null));

        Assertions.assertEquals("cg_dropped_from_session", internalCtx.getSessionVariable().getCloudCluster());
    }

    // As for a manual REFRESH, a declared group wins over the group of the session.
    @Test
    public void testDeclaredComputeGroupWinsOverSessionComputeGroup() throws Exception {
        enterCloudMode(Lists.newArrayList(ADMIN_CG, SESSION_CG, DECLARED_CG));
        MTMV mtmv = newMtmvDeclaring(DECLARED_CG);

        enterSession(SESSION_CG);
        Assertions.assertEquals(DECLARED_CG, newIncrementalCommand(true)
                .createDryRunConnectContext(mtmv).getSessionVariable().getCloudCluster());
        enterSession(SESSION_CG);
        Assertions.assertEquals(DECLARED_CG, newIncrementalCommand(false)
                .createExplainConnectContext(mtmv).getSessionVariable().getCloudCluster());
    }

    // With neither a declared group nor a group the session resolves, the existing resolution applies:
    // neither context names a group, and the dry run has nothing to re-check, even with no compute
    // group left at all.
    @Test
    public void testContextsWithoutDeclarationOrSessionComputeGroupStayUnbound() throws Exception {
        enterCloudMode(Lists.newArrayList());
        MTMV mtmv = newMtmvDeclaring(null);

        enterSession(null);
        Assertions.assertTrue(Strings.isNullOrEmpty(newIncrementalCommand(true)
                .createDryRunConnectContext(mtmv).getSessionVariable().getCloudCluster()));
        enterSession(null);
        Assertions.assertTrue(Strings.isNullOrEmpty(newIncrementalCommand(false)
                .createExplainConnectContext(mtmv).getSessionVariable().getCloudCluster()));
    }

    // ---- REFRESH /*+ SET_VAR(...) */ hint parsing and priority ----

    @Test
    public void testParseRefreshWithSetVarHint() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(query_timeout=123, exec_mem_limit='1073741824') */ "
                        + "MATERIALIZED VIEW db1.mv1 COMPLETE");
        Assertions.assertEquals(RefreshMode.COMPLETE, info.getRefreshMode());
        Assertions.assertEquals(
                ImmutableMap.of("query_timeout", "123", "exec_mem_limit", "1073741824"),
                info.getSessionVariables());

        RefreshMTMVInfo partInfo = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(query_timeout=60) */ MATERIALIZED VIEW db1.mv1 PARTITIONS (p1)");
        Assertions.assertEquals(RefreshMode.PARTITIONS, partInfo.getRefreshMode());
        Assertions.assertEquals(ImmutableMap.of("query_timeout", "60"), partInfo.getSessionVariables());
    }

    @Test
    public void testParseRefreshWithMultipleSetVarHintsLastWins() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(query_timeout=10, parallel_pipeline_task_num=2) */ "
                        + "/*+ SET_VAR(QUERY_TIMEOUT=99) */ MATERIALIZED VIEW db1.mv1 AUTO");
        Assertions.assertEquals(
                ImmutableMap.of("parallel_pipeline_task_num", "2", "QUERY_TIMEOUT", "99"),
                info.getSessionVariables());

        // Repeated mixed-case keys within a single SET_VAR block must keep the final assignment.
        RefreshMTMVInfo singleBlockMixedCase = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(query_timeout=10, QUERY_TIMEOUT=20, query_timeout=30) */ "
                        + "MATERIALIZED VIEW db1.mv1 COMPLETE");
        Assertions.assertEquals(ImmutableMap.of("query_timeout", "30"),
                singleBlockMixedCase.getSessionVariables());

        // Repeated coupled variable within a single SET_VAR block must move to final position.
        RefreshMTMVInfo singleBlockCoupled = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(query_timeout=10, max_execution_time=20000, query_timeout=30) */ "
                        + "MATERIALIZED VIEW db1.mv1 COMPLETE");
        Assertions.assertEquals(Lists.newArrayList("max_execution_time", "query_timeout"),
                Lists.newArrayList(singleBlockCoupled.getSessionVariables().keySet()));
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getComputeGroup()).thenReturn(Optional.empty());
        Mockito.when(mtmv.getWorkloadGroup()).thenReturn(Optional.empty());
        Mockito.when(mtmv.getSessionVariables()).thenReturn(Collections.emptyMap());
        ConnectContext appliedCtx = new TestRefreshMTMVCommand(singleBlockCoupled, true)
                .createDryRunConnectContext(mtmv);
        Assertions.assertEquals(30, appliedCtx.getSessionVariable().getQueryTimeoutS());
    }

    @Test
    public void testOrdinarySelectSetVarBinaryLiteralCompatibility() {
        ConnectContext selectCtx = new ConnectContext();
        StatementContext stmtCtx = new StatementContext(selectCtx,
                new org.apache.doris.qe.OriginStatement("SELECT /*+ SET_VAR(query_timeout=X'3630') */ 1", 0));
        selectCtx.setStatementContext(stmtCtx);
        selectCtx.setThreadLocalInfo();
        try {
            parser.parseSingle("SELECT /*+ SET_VAR(query_timeout=X'3630') */ 1");
            Assertions.assertEquals(60, selectCtx.getSessionVariable().getQueryTimeoutS());

            // Ordinary SELECT preserves historical LinkedHashMap in-place assignment order for coupled setters.
            String coupledSelect = "SELECT /*+ SET_VAR(query_timeout=100, max_execution_time=3600000, "
                    + "query_timeout=1) */ 1";
            selectCtx.setStatementContext(new StatementContext(selectCtx,
                    new org.apache.doris.qe.OriginStatement(coupledSelect, 0)));
            parser.parseSingle(coupledSelect);
            Assertions.assertEquals(3600, selectCtx.getSessionVariable().getQueryTimeoutS());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testParseRefreshDryRunWithSetVarHint() throws Exception {
        StatementBase stmt = parser.parseSQL(
                "REFRESH /*+ SET_VAR(query_timeout=45) */ MATERIALIZED VIEW db1.mv1 "
                        + "INCREMENTAL WITH DRY RUN LIMIT 5").get(0);
        RefreshMTMVCommand cmd = (RefreshMTMVCommand) ((LogicalPlanAdapter) stmt).getLogicalPlan();
        Assertions.assertTrue(cmd.isDryRun());
        Assertions.assertEquals(ImmutableMap.of("query_timeout", "45"),
                cmd.getRefreshMTMVInfo().getSessionVariables());
    }

    @Test
    public void testParseExplainRefreshWithSetVarHint() {
        StatementBase stmt = parser.parseSQL(
                "EXPLAIN OPTIMIZED PLAN REFRESH /*+ SET_VAR(query_timeout=45, disable_nereids_rules='') */ "
                        + "MATERIALIZED VIEW db1.mv1 INCREMENTAL").get(0);
        ExplainCommand explain = (ExplainCommand) ((LogicalPlanAdapter) stmt).getLogicalPlan();
        RefreshMTMVCommand cmd = (RefreshMTMVCommand) explain.getLogicalPlan();
        Assertions.assertEquals(
                ImmutableMap.of("query_timeout", "45", "disable_nereids_rules", ""),
                cmd.getRefreshMTMVInfo().getSessionVariables());
    }

    @Test
    public void testParseRefreshHintMisplacedRejected() {
        String[] invalidSqls = new String[] {
                "REFRESH MATERIALIZED VIEW /*+ SET_VAR(query_timeout=10) */ db1.mv1 COMPLETE",
                "REFRESH MATERIALIZED /*+ SET_VAR(query_timeout=10) */ VIEW db1.mv1 COMPLETE",
                "/*+ SET_VAR(query_timeout=10) */ REFRESH MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH MATERIALIZED VIEW db1.mv1 COMPLETE /*+ SET_VAR(query_timeout=10) */",
                "EXPLAIN /*+ SET_VAR(query_timeout=10) */ REFRESH MATERIALIZED VIEW db1.mv1 COMPLETE",
                "EXPLAIN /*+ SET_VAR(query_timeout=10) */ REFRESH MATERIALIZED VIEW db1.mv1 INCREMENTAL",
                "REFRESH MATERIALIZED VIEW /*+ SET_VAR(query_timeout=10) */ db1.mv1 INCREMENTAL WITH DRY RUN"
        };
        for (String sql : invalidSqls) {
            AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                    () -> parser.parseSQL(sql), "Expected misplaced hint failure for: " + sql);
            Assertions.assertTrue(ex.getMessage().contains("right after REFRESH"),
                    "Unexpected message for " + sql + ": " + ex.getMessage());
        }
    }

    @Test
    public void testParseRefreshHintMultiStatementIsolation() {
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        List<StatementBase> stmts = parser.parseSQL(
                "SELECT /*+ SET_VAR(query_timeout=10) */ 1; "
                        + "REFRESH MATERIALIZED VIEW db1.mv1 COMPLETE; "
                        + "REFRESH /*+ SET_VAR(query_timeout=30) */ MATERIALIZED VIEW db1.mv1 AUTO; "
                        + "SELECT /*+ SET_VAR(query_timeout=20) */ 2;");
        Assertions.assertEquals(4, stmts.size());
        RefreshMTMVCommand cmd1 = (RefreshMTMVCommand) ((LogicalPlanAdapter) stmts.get(1)).getLogicalPlan();
        Assertions.assertTrue(cmd1.getRefreshMTMVInfo().getSessionVariables().isEmpty());
        RefreshMTMVCommand cmd2 = (RefreshMTMVCommand) ((LogicalPlanAdapter) stmts.get(2)).getLogicalPlan();
        Assertions.assertEquals(ImmutableMap.of("query_timeout", "30"),
                cmd2.getRefreshMTMVInfo().getSessionVariables());

        AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                () -> parser.parseSQL(
                        "SELECT 1; /*+ SET_VAR(query_timeout=10) */ REFRESH MATERIALIZED VIEW db1.mv1 COMPLETE;"));
        Assertions.assertTrue(ex.getMessage().contains("right after REFRESH"), ex.getMessage());
    }

    @Test
    public void testParseRefreshUnsupportedAndMalformedHintsRejected() {
        String[] unsupported = new String[] {
                "REFRESH /*+ LEADING(t1, t2) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ USE_MV(mv1) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ NO_USE_MV(mv1) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ ORDERED */ MATERIALIZED VIEW db1.mv1 COMPLETE"
        };
        for (String sql : unsupported) {
            AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                    () -> parser.parseSQL(sql), "Expected unsupported hint failure for: " + sql);
            Assertions.assertTrue(ex.getMessage().contains("Only SET_VAR hint"), ex.getMessage());
        }

        String[] malformed = new String[] {
                "REFRESH /*+ */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR() */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(query_timeout) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(query_timeout= */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(query_timeout=?) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(query_timeout=DATE 'not-a-date') */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(query_timeout=[1, 2]) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(query_timeout(skew(a(1)))=10) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(123, query_timeout=10) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(query_timeout, query_timeout=10) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(disable_nereids_rules=NULL) */ MATERIALIZED VIEW db1.mv1 COMPLETE",
                "REFRESH /*+ SET_VAR(query_timeout=10) LEADING(t1) */ MATERIALIZED VIEW db1.mv1 COMPLETE"
        };
        for (String sql : malformed) {
            Assertions.assertThrows(AnalysisException.class,
                    () -> parser.parseSQL(sql), "Expected malformed hint failure for: " + sql);
        }
    }

    @Test
    public void testParseSingleAndIdentifierValueAndOrder() {
        LogicalPlan plan = parser.parseSingle(
                "REFRESH /*+ SET_VAR(query_timeout=30, disable_nereids_rules=ELIMINATE_FILTER, "
                        + "parallel_pipeline_task_num=4) */ MATERIALIZED VIEW db1.mv1 COMPLETE");
        RefreshMTMVCommand cmd = (RefreshMTMVCommand) plan;
        Assertions.assertEquals(
                Lists.newArrayList("query_timeout", "disable_nereids_rules", "parallel_pipeline_task_num"),
                Lists.newArrayList(cmd.getRefreshMTMVInfo().getSessionVariables().keySet()));
        Assertions.assertEquals("ELIMINATE_FILTER",
                cmd.getRefreshMTMVInfo().getSessionVariables().get("disable_nereids_rules"));

        AnalysisException misplacedSingle = Assertions.assertThrows(AnalysisException.class,
                () -> parser.parseSingle(
                        "REFRESH MATERIALIZED VIEW /*+ SET_VAR(query_timeout=10) */ db1.mv1 COMPLETE"));
        Assertions.assertTrue(misplacedSingle.getMessage().contains("right after REFRESH"),
                misplacedSingle.getMessage());
    }

    @Test
    public void testRefreshHintOverridesMtmvDefaultsAndMvQuerySetVar() throws Exception {
        RefreshMTMVInfo info = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(query_timeout=99, workload_group='wg_hint', "
                        + "disable_nereids_rules='', enable_materialized_view_rewrite=true, "
                        + "enable_dml_materialized_view_rewrite=true, parallel_pipeline_task_num=4) */ "
                        + "MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        TestRefreshMTMVCommand command = new TestRefreshMTMVCommand(info, true);
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getComputeGroup()).thenReturn(Optional.empty());
        Mockito.when(mtmv.getWorkloadGroup()).thenReturn(Optional.of("wg_mv"));
        Mockito.when(mtmv.getSessionVariables()).thenReturn(ImmutableMap.of("sql_mode", "STRICT_TRANS_TABLES"));
        Mockito.when(mtmv.getQuerySql()).thenReturn(
                "SELECT /*+ SET_VAR(query_timeout=10, parallel_pipeline_task_num=2, "
                        + "batch_size=1024, enable_dml_materialized_view_rewrite=true) */ 1 AS k1");

        ConnectContext internalCtx = command.createDryRunConnectContext(mtmv);
        Assertions.assertEquals("wg_hint", internalCtx.getSessionVariable().getWorkloadGroup());
        Assertions.assertTrue(internalCtx.getSessionVariable().getDisableNereidsRuleNames().isEmpty());
        // MV rewrite stays forcibly disabled across refresh/dry-run/explain to prevent self-rewrite.
        Assertions.assertFalse(internalCtx.getSessionVariable().isEnableMaterializedViewRewrite());
        Assertions.assertFalse(internalCtx.getSessionVariable().isEnableDmlMaterializedViewRewrite());
        Assertions.assertEquals(4, internalCtx.getSessionVariable().parallelPipelineTaskNum);
        Assertions.assertEquals(99, internalCtx.getSessionVariable().getQueryTimeoutS());

        // Parsing MV query SQL with conflicting SET_VAR must not clobber REFRESH hint,
        // while non-conflicting SET_VAR in MV query SQL still takes effect.
        StatementContext stmtCtx = command.createDryRunStatementContext(mtmv, internalCtx);
        LogicalPlan queryPlan = new IvmIncrRefreshManager().buildQueryPlan(mtmv);
        Assertions.assertEquals(99, internalCtx.getSessionVariable().getQueryTimeoutS());
        Assertions.assertEquals(4, internalCtx.getSessionVariable().parallelPipelineTaskNum);
        Assertions.assertEquals(1024, internalCtx.getSessionVariable().batchSize);
        Assertions.assertFalse(internalCtx.getSessionVariable().isEnableDmlMaterializedViewRewrite());

        // Re-applying SelectHintSetVar during Analyze (EliminateLogicalSelectHint) must also respect override.
        Plan hintNode = queryPlan.child(0);
        Assertions.assertInstanceOf(LogicalSelectHint.class, hintNode);
        for (SelectHint hint : ((LogicalSelectHint<?>) hintNode).getHints()) {
            if (hint instanceof SelectHintSetVar) {
                ((SelectHintSetVar) hint).setVarOnceInSql(stmtCtx);
            }
        }
        Assertions.assertEquals(99, internalCtx.getSessionVariable().getQueryTimeoutS());
        Assertions.assertEquals(4, internalCtx.getSessionVariable().parallelPipelineTaskNum);
        Assertions.assertEquals(1024, internalCtx.getSessionVariable().batchSize);
        Assertions.assertFalse(internalCtx.getSessionVariable().isEnableDmlMaterializedViewRewrite());
    }

    @Test
    public void testRefreshHintCoupledTimeoutPrecedenceBothDirections() throws Exception {
        // Direction 1: REFRESH sets query_timeout=3600, MV SQL sets max_execution_time=1000.
        RefreshMTMVInfo queryTimeoutHint = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(query_timeout=3600) */ MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        TestRefreshMTMVCommand cmd1 = new TestRefreshMTMVCommand(queryTimeoutHint, true);
        MTMV mv1 = Mockito.mock(MTMV.class);
        Mockito.when(mv1.getComputeGroup()).thenReturn(Optional.empty());
        Mockito.when(mv1.getWorkloadGroup()).thenReturn(Optional.empty());
        Mockito.when(mv1.getSessionVariables()).thenReturn(Collections.emptyMap());
        Mockito.when(mv1.getQuerySql()).thenReturn(
                "SELECT /*+ SET_VAR(max_execution_time=1000) */ 1 AS k1");
        ConnectContext ctx1 = cmd1.createDryRunConnectContext(mv1);
        StatementContext stmtCtx1 = cmd1.createDryRunStatementContext(mv1, ctx1);
        LogicalPlan plan1 = new IvmIncrRefreshManager().buildQueryPlan(mv1);
        Assertions.assertEquals(3600, ctx1.getSessionVariable().getQueryTimeoutS());
        for (SelectHint hint : ((LogicalSelectHint<?>) plan1.child(0)).getHints()) {
            if (hint instanceof SelectHintSetVar) {
                ((SelectHintSetVar) hint).setVarOnceInSql(stmtCtx1);
            }
        }
        Assertions.assertEquals(3600, ctx1.getSessionVariable().getQueryTimeoutS());

        // Direction 2: REFRESH sets max_execution_time=3600000, MV SQL sets query_timeout=1.
        RefreshMTMVInfo maxExecHint = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(max_execution_time=3600000) */ MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        TestRefreshMTMVCommand cmd2 = new TestRefreshMTMVCommand(maxExecHint, true);
        MTMV mv2 = Mockito.mock(MTMV.class);
        Mockito.when(mv2.getComputeGroup()).thenReturn(Optional.empty());
        Mockito.when(mv2.getWorkloadGroup()).thenReturn(Optional.empty());
        Mockito.when(mv2.getSessionVariables()).thenReturn(Collections.emptyMap());
        Mockito.when(mv2.getQuerySql()).thenReturn(
                "SELECT /*+ SET_VAR(query_timeout=1) */ 1 AS k1");
        ConnectContext ctx2 = cmd2.createDryRunConnectContext(mv2);
        StatementContext stmtCtx2 = cmd2.createDryRunStatementContext(mv2, ctx2);
        LogicalPlan plan2 = new IvmIncrRefreshManager().buildQueryPlan(mv2);
        Assertions.assertEquals(3600, ctx2.getSessionVariable().getQueryTimeoutS());
        for (SelectHint hint : ((LogicalSelectHint<?>) plan2.child(0)).getHints()) {
            if (hint instanceof SelectHintSetVar) {
                ((SelectHintSetVar) hint).setVarOnceInSql(stmtCtx2);
            }
        }
        Assertions.assertEquals(3600, ctx2.getSessionVariable().getQueryTimeoutS());
    }

    @Test
    public void testExplainContextDisablesMvRewriteByDefault() throws Exception {
        MTMV mtmv = newMtmvDeclaring(null);
        ConnectContext explainCtx = newIncrementalCommand(false).createExplainConnectContext(mtmv);
        Assertions.assertFalse(explainCtx.getSessionVariable().isEnableMaterializedViewRewrite());
        Assertions.assertFalse(explainCtx.getSessionVariable().isEnableDmlMaterializedViewRewrite());
    }

    @Test
    public void testRefreshHintCloudClusterOverridesDeclaredComputeGroup() throws Exception {
        enterCloudMode(Lists.newArrayList("cg_hint"));
        // Declared compute group is dropped, yet hint overrides it with an existing group.
        MTMV mtmv = newMtmvDeclaring(DECLARED_CG);

        RefreshMTMVInfo cloudClusterInfo = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(cloud_cluster='cg_hint') */ MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        Assertions.assertEquals("cg_hint",
                new TestRefreshMTMVCommand(cloudClusterInfo, true)
                        .createDryRunConnectContext(mtmv).getSessionVariable().getCloudCluster());
        Assertions.assertEquals("cg_hint",
                new TestRefreshMTMVCommand(cloudClusterInfo, false)
                        .createExplainConnectContext(mtmv).getSessionVariable().getCloudCluster());

        // Alias compute_group should behave identically.
        RefreshMTMVInfo aliasInfo = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(compute_group='cg_hint') */ MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        Assertions.assertEquals("cg_hint",
                new TestRefreshMTMVCommand(aliasInfo, true)
                        .createDryRunConnectContext(mtmv).getSessionVariable().getCloudCluster());
        Assertions.assertEquals("cg_hint",
                new TestRefreshMTMVCommand(aliasInfo, false)
                        .createExplainConnectContext(mtmv).getSessionVariable().getCloudCluster());

        // A dropped hint compute group must still be rejected by checkComputeGroupBeforeTask.
        RefreshMTMVInfo droppedHintInfo = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(cloud_cluster='cg_dropped_hint') */ MATERIALIZED VIEW db1.mv1 INCREMENTAL");
        UserException ex = Assertions.assertThrows(UserException.class,
                () -> new TestRefreshMTMVCommand(droppedHintInfo, true).createDryRunConnectContext(mtmv));
        Assertions.assertTrue(ex.getMessage().contains("Compute group 'cg_dropped_hint' not found."),
                ex.getMessage());
    }

    @Test
    public void testDryRunOuterTimeoutAlignsWithRefreshHintAndRestoresCaller() throws Exception {
        String[] hintSqls = new String[] {
                "REFRESH /*+ SET_VAR(query_timeout=3600) */ MATERIALIZED VIEW db1.mv1 INCREMENTAL WITH DRY RUN",
                "REFRESH /*+ SET_VAR(max_execution_time=3600000) */ MATERIALIZED VIEW db1.mv1 INCREMENTAL WITH DRY RUN"
        };
        for (String sql : hintSqls) {
            RefreshMTMVInfo info = extractRefreshInfo(sql);
            MTMV mtmv = Mockito.mock(MTMV.class);
            Mockito.when(mtmv.isIvm()).thenReturn(true);
            Mockito.when(mtmv.getComputeGroup()).thenReturn(Optional.empty());
            Mockito.when(mtmv.getWorkloadGroup()).thenReturn(Optional.empty());
            Mockito.when(mtmv.getSessionVariables()).thenReturn(Collections.emptyMap());
            Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
            Mockito.when(mtmv.getQuerySql()).thenReturn("SELECT 1 AS k1");

            ConnectContext callerCtx = new ConnectContext();
            callerCtx.setCommand(MysqlCommand.COM_QUERY);
            callerCtx.setStartTime();
            callerCtx.getSessionVariable().setQueryTimeoutS(1);
            long startTime = callerCtx.getStartTime();
            StmtExecutor outerExecutor = new StmtExecutor(callerCtx, sql);
            callerCtx.setExecutor(outerExecutor);
            callerCtx.setThreadLocalInfo();

            StmtExecutor internalExecutor = Mockito.mock(StmtExecutor.class);
            Mockito.doAnswer(invocation -> {
                // After 5s (> caller's 1s, < REFRESH hint's 3600s), timeoutChecker must NOT cancel.
                callerCtx.checkTimeout(startTime + 5_000L);
                Mockito.verify(internalExecutor, Mockito.never()).cancel(Mockito.any(Status.class));
                // After 3601s (> 3600s), timeoutChecker MUST cancel the internal executor with TIMEOUT.
                callerCtx.checkTimeout(startTime + 3_601_000L);
                return null;
            }).when(internalExecutor).executeInternalQueryAndSend(Mockito.any(), Mockito.any());

            TestRefreshMTMVCommand command = new TestRefreshMTMVCommand(info, mtmv, internalExecutor);
            try {
                command.dryRunRefresh(callerCtx, outerExecutor);
                ArgumentCaptor<Status> statusCaptor = ArgumentCaptor.forClass(Status.class);
                Mockito.verify(internalExecutor, Mockito.times(1)).cancel(statusCaptor.capture());
                Assertions.assertEquals(TStatusCode.TIMEOUT, statusCaptor.getValue().getErrorCode());

                // Caller's session timeout and statement override must be restored after dry run.
                Assertions.assertNull(callerCtx.getStatementQueryTimeoutOverrideS());
                Assertions.assertEquals(1, callerCtx.getQueryTimeoutS());
                Assertions.assertEquals(1, callerCtx.getSessionVariable().getQueryTimeoutS());
                Assertions.assertSame(callerCtx, ConnectContext.get());
            } finally {
                ConnectContext.remove();
            }
        }

        // Failure path must also restore caller timeout override and session state.
        RefreshMTMVInfo failInfo = extractRefreshInfo(
                "REFRESH /*+ SET_VAR(query_timeout=3600) */ MATERIALIZED VIEW db1.mv1 INCREMENTAL WITH DRY RUN");
        MTMV failMtmv = Mockito.mock(MTMV.class);
        Mockito.when(failMtmv.isIvm()).thenReturn(true);
        Mockito.when(failMtmv.getComputeGroup()).thenReturn(Optional.empty());
        Mockito.when(failMtmv.getWorkloadGroup()).thenReturn(Optional.empty());
        Mockito.when(failMtmv.getSessionVariables()).thenReturn(Collections.emptyMap());
        Mockito.when(failMtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        Mockito.when(failMtmv.getQuerySql()).thenReturn("SELECT 1 AS k1");

        ConnectContext failCallerCtx = new ConnectContext();
        failCallerCtx.setCommand(MysqlCommand.COM_QUERY);
        failCallerCtx.setStartTime();
        failCallerCtx.getSessionVariable().setQueryTimeoutS(1);
        StmtExecutor failOuterExecutor = Mockito.spy(new StmtExecutor(failCallerCtx, "SELECT 1"));
        failCallerCtx.setExecutor(failOuterExecutor);
        failCallerCtx.setThreadLocalInfo();

        StmtExecutor failingInternal = Mockito.mock(StmtExecutor.class);
        Mockito.doThrow(new RuntimeException("boom"))
                .when(failingInternal).executeInternalQueryAndSend(Mockito.any(), Mockito.any());
        TestRefreshMTMVCommand failCmd = new TestRefreshMTMVCommand(failInfo, failMtmv, failingInternal);
        try {
            Assertions.assertThrows(RuntimeException.class,
                    () -> failCmd.dryRunRefresh(failCallerCtx, failOuterExecutor));
            Assertions.assertNull(failCallerCtx.getStatementQueryTimeoutOverrideS());
            Assertions.assertEquals(1, failCallerCtx.getQueryTimeoutS());
            Assertions.assertSame(failCallerCtx, ConnectContext.get());
            // Subsequent timeout check uses the restored 1s deadline.
            failCallerCtx.checkTimeout(failCallerCtx.getStartTime() + 5_000L);
            Mockito.verify(failOuterExecutor, Mockito.atLeastOnce()).cancel(Mockito.any(Status.class));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testDryRunTimeoutDuringBuildQueryPlanAbortsBeforeExecution() throws Exception {
        String sql = "REFRESH /*+ SET_VAR(query_timeout=1) */ MATERIALIZED VIEW db1.mv1 INCREMENTAL WITH DRY RUN";
        RefreshMTMVInfo info = extractRefreshInfo(sql);
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getComputeGroup()).thenReturn(Optional.empty());
        Mockito.when(mtmv.getWorkloadGroup()).thenReturn(Optional.empty());
        Mockito.when(mtmv.getSessionVariables()).thenReturn(Collections.emptyMap());
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        Mockito.when(mtmv.getQuerySql()).thenReturn("SELECT 1 AS k1");

        ConnectContext callerCtx = new ConnectContext();
        callerCtx.setCommand(MysqlCommand.COM_QUERY);
        callerCtx.setStartTime();
        callerCtx.getSessionVariable().setQueryTimeoutS(3600);
        long startTime = callerCtx.getStartTime();
        StmtExecutor outerExecutor = new StmtExecutor(callerCtx, sql);
        callerCtx.setExecutor(outerExecutor);
        callerCtx.setThreadLocalInfo();

        IvmIncrRefreshManager manager = Mockito.mock(IvmIncrRefreshManager.class);
        Mockito.when(manager.buildQueryPlan(mtmv)).thenAnswer(invocation -> {
            // Simulate timeout firing after 2s (> hinted 1s) during buildQueryPlan before delegate installation.
            callerCtx.checkTimeout(startTime + 2_000L);
            return new IvmIncrRefreshManager().buildQueryPlan(mtmv);
        });
        StmtExecutor internalExecutor = Mockito.mock(StmtExecutor.class);
        TestRefreshMTMVCommand command = new TestRefreshMTMVCommand(info, manager, mtmv, internalExecutor);
        try {
            UserException ex = Assertions.assertThrows(UserException.class,
                    () -> command.dryRunRefresh(callerCtx, outerExecutor));
            Assertions.assertTrue(ex.getMessage().contains("timeout"), ex.getMessage());
            ArgumentCaptor<Status> statusCaptor = ArgumentCaptor.forClass(Status.class);
            Mockito.verify(internalExecutor, Mockito.times(1)).cancel(statusCaptor.capture());
            Assertions.assertEquals(TStatusCode.TIMEOUT, statusCaptor.getValue().getErrorCode());
            Mockito.verify(internalExecutor, Mockito.never())
                    .executeInternalQueryAndSend(Mockito.any(), Mockito.any());
            Assertions.assertNull(callerCtx.getStatementQueryTimeoutOverrideS());
            Assertions.assertEquals(3600, callerCtx.getQueryTimeoutS());
            Assertions.assertSame(callerCtx, ConnectContext.get());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testRefreshHintsPrecedenceAndLockedRewriteFlags() {
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getSessionVariables()).thenReturn(Collections.emptyMap());
        Mockito.when(mtmv.getWorkloadGroup()).thenReturn(Optional.of("wg_mv_prop"));
        Mockito.when(mtmv.getRefreshHints()).thenReturn(MTMVRefreshHints.parse(
                "SET_VAR(query_timeout=600, workload_group='wg_refresh_hint', "
                        + "parallel_pipeline_task_num=4, enable_materialized_view_rewrite=true, "
                        + "enable_dml_materialized_view_rewrite=true)"));

        // 1. Auto/scheduled refresh (no manual REFRESH hint): refresh_hints overrides MV defaults
        //    and marks variables overridden so MV SQL SET_VAR cannot clobber them.
        ConnectContext autoCtx = MTMVPlanUtil.createMTMVRefreshContext(
                mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK, null);
        Assertions.assertEquals(600, autoCtx.getSessionVariable().getQueryTimeoutS());
        Assertions.assertEquals("wg_refresh_hint", autoCtx.getSessionVariable().getWorkloadGroup());
        Assertions.assertEquals(4, autoCtx.getSessionVariable().parallelPipelineTaskNum);
        Assertions.assertFalse(autoCtx.getSessionVariable().isEnableMaterializedViewRewrite());
        Assertions.assertFalse(autoCtx.getSessionVariable().isEnableDmlMaterializedViewRewrite());
        Assertions.assertTrue(autoCtx.isSessionVarOverridden("query_timeout"));
        Assertions.assertTrue(autoCtx.isSessionVarOverridden("workload_group"));

        // Applying an MV query SQL SET_VAR must not override MV refresh_hints.
        SelectHintSetVar mvSqlHint = new SelectHintSetVar("SET_VAR", ImmutableMap.of(
                "query_timeout", Optional.of("100"),
                "max_execution_time", Optional.of("50000"),
                "parallel_pipeline_task_num", Optional.of("1")));
        StatementContext stmtCtx = new StatementContext(autoCtx, null);
        autoCtx.setStatementContext(stmtCtx);
        mvSqlHint.setVarOnceInSql(stmtCtx);
        Assertions.assertEquals(600, autoCtx.getSessionVariable().getQueryTimeoutS());
        Assertions.assertEquals(4, autoCtx.getSessionVariable().parallelPipelineTaskNum);

        // 2. Manual REFRESH SET_VAR overrides MV refresh_hints (including coupled timeout vars).
        ConnectContext manualCtx = MTMVPlanUtil.createMTMVRefreshContext(
                mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK,
                ImmutableMap.of("max_execution_time", "10000", "workload_group", "wg_manual"));
        Assertions.assertEquals(10_000, manualCtx.getSessionVariable().getMaxExecutionTimeMS());
        Assertions.assertEquals(10, manualCtx.getSessionVariable().getQueryTimeoutS());
        Assertions.assertEquals("wg_manual", manualCtx.getSessionVariable().getWorkloadGroup());
        Assertions.assertEquals(4, manualCtx.getSessionVariable().parallelPipelineTaskNum);
        Assertions.assertFalse(manualCtx.getSessionVariable().isEnableMaterializedViewRewrite());
        Assertions.assertFalse(manualCtx.getSessionVariable().isEnableDmlMaterializedViewRewrite());
    }

    @Test
    public void testRefreshHintsCloudComputeGroupPrecedence() {
        enterCloudMode(Lists.newArrayList(ADMIN_CG, DECLARED_CG, SESSION_CG, "cg_hint", "cg_manual"));

        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getSessionVariables()).thenReturn(Collections.emptyMap());
        Mockito.when(mtmv.getWorkloadGroup()).thenReturn(Optional.empty());
        Mockito.when(mtmv.getComputeGroup()).thenReturn(Optional.of(DECLARED_CG));
        Mockito.when(mtmv.getRefreshHints()).thenReturn(MTMVRefreshHints.parse("SET_VAR(compute_group='cg_hint')"));

        // MV refresh_hints compute_group beats MV compute_group property.
        ConnectContext autoCtx = MTMVPlanUtil.createMTMVRefreshContext(
                mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK, null);
        Optional<String> boundAuto = MTMVPlanUtil.bindRefreshComputeGroup(autoCtx, mtmv.getComputeGroup(), SESSION_CG);
        Assertions.assertEquals(Optional.of("cg_hint"), boundAuto);
        Assertions.assertEquals("cg_hint", autoCtx.getSessionVariable().getCloudCluster());

        // Manual REFRESH compute_group hint beats MV refresh_hints compute_group.
        ConnectContext manualCtx = MTMVPlanUtil.createMTMVRefreshContext(
                mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK,
                ImmutableMap.of("compute_group", "cg_manual"));
        Optional<String> boundManual = MTMVPlanUtil.bindRefreshComputeGroup(
                manualCtx, mtmv.getComputeGroup(), SESSION_CG);
        Assertions.assertEquals(Optional.of("cg_manual"), boundManual);
        Assertions.assertEquals("cg_manual", manualCtx.getSessionVariable().getCloudCluster());
    }

    @Test
    public void testMtmvGetRefreshHintsAndShowCreateEscaping() {
        MTMV mtmv = new MTMV();
        Map<String, String> mvProps = com.google.common.collect.Maps.newLinkedHashMap();
        mvProps.put(PropertyAnalyzer.PROPERTIES_REFRESH_HINTS, "SET_VAR(workload_group=\"normal\", query_timeout=600)");
        Deencapsulation.setField(mtmv, "mvProperties", mvProps);

        MTMVRefreshHints first = mtmv.getRefreshHints();
        Assertions.assertEquals(
                ImmutableMap.of("workload_group", "normal", "query_timeout", "600"),
                first.getSessionVariables());
        // Repeated calls with unchanged raw property string hit the cache and return the same instance.
        Assertions.assertSame(first, mtmv.getRefreshHints());

        // Updating raw property string invalidates the cache automatically.
        mvProps.put(PropertyAnalyzer.PROPERTIES_REFRESH_HINTS, "SET_VAR(query_timeout=300)");
        MTMVRefreshHints updated = mtmv.getRefreshHints();
        Assertions.assertEquals(ImmutableMap.of("query_timeout", "300"), updated.getSessionVariables());
        Assertions.assertNotSame(first, updated);

        String rawWithQuotesAndSlash = "SET_VAR(workload_group=\"normal\", query_timeout=\"6\\1\")";
        mvProps.put(PropertyAnalyzer.PROPERTIES_REFRESH_HINTS, rawWithQuotesAndSlash);

        // Default SQL mode: doubles inner quotes and escapes backslashes; round-trips identically.
        String defaultRendered = SqlModeHelper.withSqlMode(SqlModeHelper.MODE_DEFAULT, () -> {
            StringBuilder sb = new StringBuilder();
            Deencapsulation.invoke(Env.class, "addMTMVPropertyInfo", mtmv, sb);
            return sb.toString();
        });
        String expectedDefaultProp = ",\n\"refresh_hints\" = \"SET_VAR(workload_group=\"\"normal\"\", query_timeout=\"\"6\\\\1\"\")\"";
        Assertions.assertEquals(expectedDefaultProp, defaultRendered);
        String defaultLiteral = defaultRendered.substring(defaultRendered.indexOf(" = ") + 3);
        Assertions.assertEquals(rawWithQuotesAndSlash, SqlModeHelper.withSqlMode(
                SqlModeHelper.MODE_DEFAULT, () -> SqlLiteralUtils.parseStringLiteral(defaultLiteral)));

        // NO_BACKSLASH_ESCAPES mode: doubles inner quotes and preserves literal backslashes; round-trips identically.
        String noBackslashRendered = SqlModeHelper.withSqlMode(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES, () -> {
            StringBuilder sb = new StringBuilder();
            Deencapsulation.invoke(Env.class, "addMTMVPropertyInfo", mtmv, sb);
            return sb.toString();
        });
        String expectedNoBackslashProp = ",\n\"refresh_hints\" = \"SET_VAR(workload_group=\"\"normal\"\", query_timeout=\"\"6\\1\"\")\"";
        Assertions.assertEquals(expectedNoBackslashProp, noBackslashRendered);
        String noBackslashLiteral = noBackslashRendered.substring(noBackslashRendered.indexOf(" = ") + 3);
        Assertions.assertEquals(rawWithQuotesAndSlash, SqlModeHelper.withSqlMode(
                SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES, () -> SqlLiteralUtils.parseStringLiteral(noBackslashLiteral)));

        mvProps.put(PropertyAnalyzer.PROPERTIES_REFRESH_HINTS, "");
        Assertions.assertSame(MTMVRefreshHints.EMPTY, mtmv.getRefreshHints());
        Assertions.assertTrue(mtmv.getRefreshHints().isEmpty());
        Assertions.assertNull(Deencapsulation.getField(mtmv, "cachedRefreshHints"));

        // Explicit manual override shadows a stored value before VariableMgr.setVar runs.
        MTMV mvWithInvalidStored = Mockito.mock(MTMV.class);
        Mockito.when(mvWithInvalidStored.getSessionVariables()).thenReturn(Collections.emptyMap());
        Mockito.when(mvWithInvalidStored.getWorkloadGroup()).thenReturn(Optional.empty());
        Mockito.when(mvWithInvalidStored.getRefreshHints()).thenReturn(
                MTMVRefreshHints.parse("SET_VAR(query_timeout='not_a_number', parallel_pipeline_task_num=2)"));
        ConnectContext shadowedCtx = MTMVPlanUtil.createMTMVRefreshContext(
                mvWithInvalidStored, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK,
                ImmutableMap.of("QUERY_TIMEOUT", "123"));
        Assertions.assertEquals(123, shadowedCtx.getSessionVariable().getQueryTimeoutS());
        Assertions.assertEquals(2, shadowedCtx.getSessionVariable().parallelPipelineTaskNum);
    }

    private static class TestRefreshMTMVCommand extends RefreshMTMVCommand {
        private final IvmIncrRefreshManager manager;
        private final MTMV stubMtmv;
        private final StmtExecutor stubInternalExecutor;

        TestRefreshMTMVCommand(RefreshMTMVInfo info, boolean dryRun) {
            super(info, false, dryRun, Optional.empty());
            this.manager = new IvmIncrRefreshManager();
            this.stubMtmv = null;
            this.stubInternalExecutor = null;
        }

        TestRefreshMTMVCommand(RefreshMTMVInfo info, IvmIncrRefreshManager manager) {
            super(info, false, false, Optional.empty());
            this.manager = manager;
            this.stubMtmv = null;
            this.stubInternalExecutor = null;
        }

        TestRefreshMTMVCommand(RefreshMTMVInfo info, MTMV stubMtmv, StmtExecutor stubInternalExecutor) {
            this(info, new IvmIncrRefreshManager(), stubMtmv, stubInternalExecutor);
        }

        TestRefreshMTMVCommand(RefreshMTMVInfo info, IvmIncrRefreshManager manager,
                MTMV stubMtmv, StmtExecutor stubInternalExecutor) {
            super(info, false, true, Optional.empty());
            this.manager = manager;
            this.stubMtmv = stubMtmv;
            this.stubInternalExecutor = stubInternalExecutor;
        }

        @Override
        IvmIncrRefreshManager createIvmIncrRefreshManager() {
            return manager;
        }

        @Override
        MTMV getMtmv() throws org.apache.doris.common.AnalysisException,
                org.apache.doris.common.MetaNotFoundException {
            return stubMtmv != null ? stubMtmv : super.getMtmv();
        }

        @Override
        StmtExecutor createInternalStmtExecutor(ConnectContext internalCtx, LogicalPlanAdapter adapter) {
            return stubInternalExecutor != null ? stubInternalExecutor
                    : super.createInternalStmtExecutor(internalCtx, adapter);
        }

        @Override
        public LogicalPlan createRefreshCommand(MTMV mtmv, StatementContext statementContext) throws Exception {
            return super.createRefreshCommand(mtmv, statementContext);
        }
    }
}
