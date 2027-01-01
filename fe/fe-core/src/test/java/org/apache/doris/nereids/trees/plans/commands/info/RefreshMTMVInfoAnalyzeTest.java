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

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.analysis.AllPartitionDesc;
import org.apache.doris.analysis.ResourceTypeEnum;
import org.apache.doris.analysis.SinglePartitionDesc;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.NameSpaceContext;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.MTMVRefreshEnum.BuildMode;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshMethod;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshTrigger;
import org.apache.doris.mtmv.MTMVRefreshInfo;
import org.apache.doris.mtmv.MTMVRefreshTriggerInfo;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo.RefreshMode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.VariableMgr;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Tests for RefreshMTMVInfo.analyze() constraint validation of INCREMENTAL/PARTITIONS modes.
 */
public class RefreshMTMVInfoAnalyzeTest {

    private MockedStatic<Env> mockedEnvStatic;
    private MockedStatic<MTMVPartitionUtil> mockedPartitionUtilStatic;

    private Env env;
    private InternalCatalog catalog;
    private Database db;
    private ConnectContext ctx;
    private AccessControllerManager accessManager;

    private MTMV completeMtmv;
    private MTMV completePartitionMtmv;
    private MTMV partitionMtmv;
    private MTMV ivmMtmv;
    private MTMV autoWithIvmMtmv;
    private MTMV autoPartitionMtmv;
    private MTMV autoSelfManageMtmv;

    @BeforeEach
    public void setUp() throws Exception {
        env = Mockito.mock(Env.class);
        catalog = Mockito.mock(InternalCatalog.class);
        db = Mockito.mock(Database.class);
        ctx = Mockito.mock(ConnectContext.class);
        accessManager = Mockito.mock(AccessControllerManager.class);

        completeMtmv = createMtmv(RefreshMethod.COMPLETE, MTMVPartitionType.SELF_MANAGE, false);
        completePartitionMtmv = createMtmv(RefreshMethod.COMPLETE, MTMVPartitionType.FOLLOW_BASE_TABLE, false);
        partitionMtmv = createMtmv(RefreshMethod.PARTITIONS, MTMVPartitionType.FOLLOW_BASE_TABLE, false);
        ivmMtmv = createMtmv(RefreshMethod.INCREMENTAL, MTMVPartitionType.FOLLOW_BASE_TABLE, true);
        autoWithIvmMtmv = createMtmv(RefreshMethod.AUTO, MTMVPartitionType.FOLLOW_BASE_TABLE, true);
        autoPartitionMtmv = createMtmv(RefreshMethod.AUTO, MTMVPartitionType.FOLLOW_BASE_TABLE, false);
        autoSelfManageMtmv = createMtmv(RefreshMethod.AUTO, MTMVPartitionType.SELF_MANAGE, false);

        // Stub ConnectContext to return a valid NameSpaceContext.
        // TableNameInfo is always fully-qualified (internal, db1, mv1), so only the no-arg
        // NameSpaceContext path is used and ctx.getNameSpaceContext() just needs to return
        // a non-null value.
        Mockito.when(ctx.getNameSpaceContext())
                .thenReturn(new NameSpaceContext("internal", "db1", 0L));
        Mockito.when(ctx.getEnv()).thenReturn(env);

        // Allow privilege check to pass
        Mockito.when(accessManager.checkTblPriv(
                Mockito.any(ConnectContext.class),
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
                Mockito.any(PrivPredicate.class)))
                .thenReturn(true);

        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getName()).thenReturn("internal");

        // Static mocks for Env factory methods
        mockedEnvStatic = Mockito.mockStatic(Env.class);
        mockedEnvStatic.when(Env::getCurrentEnv).thenReturn(env);
        mockedEnvStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);

        mockedPartitionUtilStatic = Mockito.mockStatic(MTMVPartitionUtil.class);
        SinglePartitionDesc p1 = Mockito.mock(SinglePartitionDesc.class);
        SinglePartitionDesc p2 = Mockito.mock(SinglePartitionDesc.class);
        Mockito.when(p1.getPartitionName()).thenReturn("p1");
        Mockito.when(p2.getPartitionName()).thenReturn("p2");
        mockedPartitionUtilStatic.when(() -> MTMVPartitionUtil.getPartitionDescsByRelatedTable(
                Mockito.anyMap(), Mockito.any(MTMVPartitionInfo.class), Mockito.anyMap(), Mockito.anyList()))
                .thenReturn(Lists.<AllPartitionDesc>newArrayList(p1, p2));

        Mockito.when(catalog.getDbOrDdlException(Mockito.anyString())).thenReturn(db);
    }

    @AfterEach
    public void tearDown() {
        if (mockedEnvStatic != null) {
            mockedEnvStatic.close();
        }
        if (mockedPartitionUtilStatic != null) {
            mockedPartitionUtilStatic.close();
        }
    }

    private void setupMvLookup(MTMV mtmv) throws Exception {
        Mockito.when(db.getTableOrMetaException("mv1", TableIf.TableType.MATERIALIZED_VIEW))
                .thenReturn(mtmv);
    }

    private MTMV createMtmv(RefreshMethod method, MTMVPartitionType partitionType, boolean enableIvm)
            throws org.apache.doris.common.AnalysisException {
        MTMV mtmv = Mockito.mock(MTMV.class);
        MTMVPartitionInfo partitionInfo = Mockito.mock(MTMVPartitionInfo.class);
        Mockito.when(partitionInfo.getPartitionType()).thenReturn(partitionType);
        Mockito.when(partitionInfo.getPctTables()).thenReturn(Sets.newHashSet());
        Mockito.when(mtmv.getRefreshInfo()).thenReturn(new MTMVRefreshInfo(
                BuildMode.DEFERRED, method, new MTMVRefreshTriggerInfo(RefreshTrigger.MANUAL)));
        Mockito.when(mtmv.getMvPartitionInfo()).thenReturn(partitionInfo);
        Mockito.when(mtmv.isIvm()).thenReturn(enableIvm);
        Mockito.when(mtmv.getTableProperty()).thenReturn(new TableProperty(Maps.newHashMap()));
        Mockito.when(mtmv.getMvProperties()).thenReturn(Maps.newHashMap());
        Mockito.when(mtmv.getPartitionColumns()).thenReturn(Lists.newArrayList());
        return mtmv;
    }

    private AnalysisException analyzeAndGetException(RefreshMTMVInfo info) {
        try {
            info.analyze(ctx);
            return Assertions.fail("Expected AnalysisException");
        } catch (AnalysisException e) {
            return e;
        }
    }

    private RefreshMTMVInfo createInfo(RefreshMode mode) {
        return new RefreshMTMVInfo(
                new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                ImmutableList.of(),
                mode);
    }

    private RefreshMTMVInfo createInfoWithPartitions(RefreshMode mode) {
        return createInfoWithPartitions(mode, RefreshMTMVInfo.defaultAllowFallback(mode));
    }

    private RefreshMTMVInfo createInfoWithPartitions(RefreshMode mode, boolean allowFallback) {
        return new RefreshMTMVInfo(
                new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                Lists.newArrayList("p1", "p2"),
                mode,
                allowFallback);
    }

    // TC-8-5: PARTITIONS MV executing REFRESH ... INCREMENTAL should error
    @Test
    public void testRefreshIncrementalOnPartitionsMVRejected() throws Exception {
        setupMvLookup(partitionMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.INCREMENTAL);
        AnalysisException exception = analyzeAndGetException(info);
        Assertions.assertTrue(exception.getMessage().contains("INCREMENTAL"));
    }

    // TC-8-6: PARTITIONS MV can be manually refreshed by PARTITIONS
    @Test
    public void testRefreshPartitionsOnPartitionsMVAllowed() throws Exception {
        setupMvLookup(partitionMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.PARTITIONS);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshIncrementalFallbackOnPartitionsMVRejected() throws Exception {
        setupMvLookup(partitionMtmv);
        RefreshMTMVInfo info = new RefreshMTMVInfo(
                new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                ImmutableList.of(),
                RefreshMode.INCREMENTAL,
                true);
        AnalysisException exception = analyzeAndGetException(info);
        Assertions.assertTrue(exception.getMessage().contains("INCREMENTAL"));
    }

    @Test
    public void testRefreshCompleteFallbackRejected() throws Exception {
        setupMvLookup(partitionMtmv);
        RefreshMTMVInfo info = new RefreshMTMVInfo(
                new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                ImmutableList.of(),
                RefreshMode.COMPLETE,
                true);
        AnalysisException exception = analyzeAndGetException(info);
        Assertions.assertTrue(exception.getMessage().contains("COMPLETE"));
        Assertions.assertTrue(exception.getMessage().contains("FALLBACK"));
    }

    // TC-8-7: IVM-capable MV executing REFRESH ... COMPLETE should succeed
    @Test
    public void testRefreshCompleteOnIvmMVAllowed() throws Exception {
        setupMvLookup(ivmMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.COMPLETE);
        info.analyze(ctx);
    }

    // TC-8-8: IVM-capable MV executing old PARTITION (p1, p2) partitionSpec should error
    @Test
    public void testPartitionSpecOnIvmMVRejected() throws Exception {
        setupMvLookup(ivmMtmv);
        RefreshMTMVInfo info = createInfoWithPartitions(RefreshMode.INCREMENTAL, false);
        AnalysisException exception = analyzeAndGetException(info);
        Assertions.assertTrue(exception.getMessage().contains("partitionSpec"));
        Assertions.assertTrue(exception.getMessage().contains("PARTITIONS"));
    }

    @Test
    public void testPartitionSpecOnCompleteMVAllowedForCompatibility() throws Exception {
        setupMvLookup(completePartitionMtmv);
        RefreshMTMVInfo info = createInfoWithPartitions(RefreshMode.PARTITIONS, false);
        info.analyze(ctx);
    }

    @Test
    public void testPartitionSpecOnPartitionsMVAllowedForCompatibility() throws Exception {
        setupMvLookup(partitionMtmv);
        RefreshMTMVInfo info = createInfoWithPartitions(RefreshMode.PARTITIONS, false);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshAutoOnIvmMVAllowedForCompatibility() throws Exception {
        setupMvLookup(ivmMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.AUTO);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshAutoOnCompleteMVAllowedForCompatibility() throws Exception {
        setupMvLookup(completeMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.AUTO);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshAutoOnPartitionsMVAllowedForCompatibility() throws Exception {
        setupMvLookup(partitionMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.AUTO);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshAutoOnAutoMVAllowedForCompatibility() throws Exception {
        setupMvLookup(autoWithIvmMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.AUTO);
        info.analyze(ctx);
    }

    // IVM-capable MV with REFRESH ... INCREMENTAL should succeed
    @Test
    public void testRefreshIncrementalOnIvmMVAllowed() throws Exception {
        setupMvLookup(ivmMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.INCREMENTAL);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshPartitionsOnIvmMVAllowed() throws Exception {
        setupMvLookup(ivmMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.PARTITIONS);
        info.analyze(ctx);
    }

    // COMPLETE MV with REFRESH ... COMPLETE should succeed
    @Test
    public void testRefreshCompleteOnCompleteMVAllowed() throws Exception {
        setupMvLookup(completeMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.COMPLETE);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshPartitionsOnCompleteMVRejected() throws Exception {
        setupMvLookup(completeMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.PARTITIONS);
        AnalysisException exception = analyzeAndGetException(info);
        Assertions.assertTrue(exception.getMessage().contains("PARTITIONS"));
    }

    // AUTO MV with IvmInfo: REFRESH ... INCREMENTAL should succeed (has IVM capability)
    @Test
    public void testRefreshIncrementalOnAutoMVWithIvmAllowed() throws Exception {
        setupMvLookup(autoWithIvmMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.INCREMENTAL);
        info.analyze(ctx);
    }

    // AUTO MV with IvmInfo: old partitionSpec should be rejected
    @Test
    public void testPartitionSpecOnAutoMVWithIvmRejected() throws Exception {
        setupMvLookup(autoWithIvmMtmv);
        RefreshMTMVInfo info = createInfoWithPartitions(RefreshMode.AUTO);
        AnalysisException exception = analyzeAndGetException(info);
        Assertions.assertTrue(exception.getMessage().contains("partitionSpec"));
    }

    @Test
    public void testRefreshPartitionsOnAutoPartitionMVAllowed() throws Exception {
        setupMvLookup(autoPartitionMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.PARTITIONS);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshIncrementalOnAutoPartitionMVRejected() throws Exception {
        setupMvLookup(autoPartitionMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.INCREMENTAL);
        AnalysisException exception = analyzeAndGetException(info);
        Assertions.assertTrue(exception.getMessage().contains("INCREMENTAL"));
    }

    @Test
    public void testRefreshCompleteOnAutoSelfManageMVAllowed() throws Exception {
        setupMvLookup(autoSelfManageMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.COMPLETE);
        info.analyze(ctx);
    }

    @Test
    public void testRefreshPartitionsOnAutoSelfManageMVRejected() throws Exception {
        setupMvLookup(autoSelfManageMtmv);
        RefreshMTMVInfo info = createInfo(RefreshMode.PARTITIONS);
        AnalysisException exception = analyzeAndGetException(info);
        Assertions.assertTrue(exception.getMessage().contains("PARTITIONS"));
    }

    @Test
    public void testAnalyzeValidSetVarHintDoesNotMutateCallerSession() throws Exception {
        setupMvLookup(completeMtmv);
        ConnectContext realCallerCtx = new ConnectContext();
        realCallerCtx.setEnv(env);
        int origTimeout = realCallerCtx.getSessionVariable().getQueryTimeoutS();
        String origTraceId = realCallerCtx.traceId();
        realCallerCtx.setThreadLocalInfo();
        try {
            RefreshMTMVInfo info = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(),
                    RefreshMode.COMPLETE,
                    false,
                    ImmutableMap.of("query_timeout", String.valueOf(origTimeout + 100),
                            "session_context", "trace_id:refresh_hint_trace"));
            info.analyze(realCallerCtx);
            Assertions.assertEquals(origTimeout, realCallerCtx.getSessionVariable().getQueryTimeoutS());
            Assertions.assertEquals(origTraceId, realCallerCtx.traceId());
            Assertions.assertSame(realCallerCtx, ConnectContext.get());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testAnalyzeUnknownSessionVarRejected() throws Exception {
        setupMvLookup(completeMtmv);
        ConnectContext realCallerCtx = new ConnectContext();
        realCallerCtx.setEnv(env);
        realCallerCtx.setThreadLocalInfo();
        try {
            RefreshMTMVInfo info = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(),
                    RefreshMode.COMPLETE,
                    false,
                    ImmutableMap.of("non_existent_refresh_var_xyz", "1"));
            AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                    () -> info.analyze(realCallerCtx));
            Assertions.assertTrue(ex.getMessage().contains("non_existent_refresh_var_xyz"), ex.getMessage());
            Assertions.assertSame(realCallerCtx, ConnectContext.get());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testAnalyzeInvalidSessionVarValueRejected() throws Exception {
        setupMvLookup(completeMtmv);
        ConnectContext realCallerCtx = new ConnectContext();
        realCallerCtx.setEnv(env);
        realCallerCtx.setThreadLocalInfo();
        try {
            RefreshMTMVInfo info = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(),
                    RefreshMode.COMPLETE,
                    false,
                    ImmutableMap.of("query_timeout", "not_a_number"));
            AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                    () -> info.analyze(realCallerCtx));
            Assertions.assertTrue(ex.getMessage().contains("query_timeout"), ex.getMessage());
            Assertions.assertSame(realCallerCtx, ConnectContext.get());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testAnalyzeReadOnlySessionVarRejected() throws Exception {
        setupMvLookup(completeMtmv);
        RefreshMTMVInfo info = new RefreshMTMVInfo(
                new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                ImmutableList.of(),
                RefreshMode.COMPLETE,
                false,
                ImmutableMap.of("version_comment", "custom"));
        AnalysisException ex = analyzeAndGetException(info);
        Assertions.assertTrue(ex.getMessage().contains("version_comment"), ex.getMessage());
    }

    @Test
    public void testAnalyzePrivilegedHintVariablesEnforceCallerRbac() throws Exception {
        setupMvLookup(completeMtmv);
        ConnectContext restrictedCaller = new ConnectContext();
        restrictedCaller.setEnv(env);
        UserIdentity restrictedUser = UserIdentity.createAnalyzedUserIdentWithIp("restricted_user", "%");
        restrictedCaller.setCurrentUserIdentity(restrictedUser);

        // 1. workload_group: empty value and unauthorized group rejected.
        RefreshMTMVInfo emptyWg = new RefreshMTMVInfo(
                new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                ImmutableList.of(), RefreshMode.COMPLETE, false,
                ImmutableMap.of("workload_group", ""));
        AnalysisException emptyWgEx = Assertions.assertThrows(AnalysisException.class,
                () -> emptyWg.analyze(restrictedCaller));
        Assertions.assertTrue(emptyWgEx.getMessage().contains("workload_group"), emptyWgEx.getMessage());

        Mockito.when(accessManager.checkWorkloadGroupPriv(
                Mockito.eq(restrictedCaller), Mockito.eq("wg_secret"), Mockito.eq(PrivPredicate.USAGE)))
                .thenReturn(false);
        RefreshMTMVInfo deniedWg = new RefreshMTMVInfo(
                new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                ImmutableList.of(), RefreshMode.COMPLETE, false,
                ImmutableMap.of("workload_group", "wg_secret"));
        AnalysisException deniedWgEx = Assertions.assertThrows(AnalysisException.class,
                () -> deniedWg.analyze(restrictedCaller));
        Assertions.assertTrue(deniedWgEx.getMessage().contains("wg_secret"), deniedWgEx.getMessage());

        // 2. default_ai_resource: unauthorized resource rejected.
        Mockito.when(accessManager.checkResourcePriv(
                Mockito.eq(restrictedCaller), Mockito.eq("ai_secret"), Mockito.eq(PrivPredicate.USAGE)))
                .thenReturn(false);
        RefreshMTMVInfo deniedAi = new RefreshMTMVInfo(
                new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                ImmutableList.of(), RefreshMode.COMPLETE, false,
                ImmutableMap.of("default_ai_resource", "ai_secret"));
        AnalysisException deniedAiEx = Assertions.assertThrows(AnalysisException.class,
                () -> deniedAi.analyze(restrictedCaller));
        Assertions.assertTrue(deniedAiEx.getMessage().contains("ai_secret"), deniedAiEx.getMessage());

        // 3. cloud_cluster / compute_group in cloud mode: empty, unauthorized, and missing rejected.
        String origDeployMode = Config.deploy_mode;
        String origCloudUniqueId = Config.cloud_unique_id;
        try {
            Config.deploy_mode = "cloud";
            Config.cloud_unique_id = "";
            CloudSystemInfoService cloudSysInfo = Mockito.mock(CloudSystemInfoService.class);
            Mockito.when(cloudSysInfo.getCloudClusterNames()).thenReturn(Lists.newArrayList("cg_ok"));
            mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(cloudSysInfo);

            RefreshMTMVInfo emptyCg = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(), RefreshMode.COMPLETE, false,
                    ImmutableMap.of("cloud_cluster", ""));
            AnalysisException emptyCgEx = Assertions.assertThrows(AnalysisException.class,
                    () -> emptyCg.analyze(restrictedCaller));
            Assertions.assertTrue(emptyCgEx.getMessage().contains("cloud_cluster"), emptyCgEx.getMessage());

            Mockito.when(accessManager.checkCloudPriv(
                    Mockito.eq(restrictedUser), Mockito.eq("cg_secret"),
                    Mockito.eq(PrivPredicate.USAGE), Mockito.eq(ResourceTypeEnum.CLUSTER)))
                    .thenReturn(false);
            RefreshMTMVInfo deniedCg = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(), RefreshMode.COMPLETE, false,
                    ImmutableMap.of("compute_group", "cg_secret"));
            AnalysisException deniedCgEx = Assertions.assertThrows(AnalysisException.class,
                    () -> deniedCg.analyze(restrictedCaller));
            Assertions.assertTrue(deniedCgEx.getMessage().contains("USAGE denied"), deniedCgEx.getMessage());

            Mockito.when(accessManager.checkCloudPriv(
                    Mockito.eq(restrictedUser), Mockito.eq("cg_missing"),
                    Mockito.eq(PrivPredicate.USAGE), Mockito.eq(ResourceTypeEnum.CLUSTER)))
                    .thenReturn(true);
            RefreshMTMVInfo missingCg = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(), RefreshMode.COMPLETE, false,
                    ImmutableMap.of("cloud_cluster", "cg_missing"));
            AnalysisException missingCgEx = Assertions.assertThrows(AnalysisException.class,
                    () -> missingCg.analyze(restrictedCaller));
            Assertions.assertTrue(missingCgEx.getMessage().contains("cg_missing"), missingCgEx.getMessage());
        } finally {
            Config.deploy_mode = origDeployMode;
            Config.cloud_unique_id = origCloudUniqueId;
        }
    }

    @Test
    public void testAnalyzeStaticSessionVarRejectedWithoutMutatingSharedState() throws Exception {
        setupMvLookup(completeMtmv);
        boolean origSyncLoad = SessionVariable.cloudEnableMultiClusterSyncLoad;
        SessionVariable.cloudEnableMultiClusterSyncLoad = false;
        ConnectContext realCallerCtx = new ConnectContext();
        realCallerCtx.setEnv(env);
        realCallerCtx.setThreadLocalInfo();
        try {
            // Mixed hint with an invalid later variable must reject before touching the static field.
            java.util.Map<String, String> mixedVars = Maps.newLinkedHashMap();
            mixedVars.put(SessionVariable.CLOUD_ENABLE_MULTI_CLUSTER_SYNC_LOAD, "true");
            mixedVars.put("query_timeout", "bad");
            RefreshMTMVInfo mixedInfo = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(), RefreshMode.COMPLETE, false, mixedVars);
            AnalysisException mixedEx = Assertions.assertThrows(AnalysisException.class,
                    () -> mixedInfo.analyze(realCallerCtx));
            Assertions.assertTrue(mixedEx.getMessage().contains(SessionVariable.CLOUD_ENABLE_MULTI_CLUSTER_SYNC_LOAD),
                    mixedEx.getMessage());
            Assertions.assertFalse(SessionVariable.cloudEnableMultiClusterSyncLoad);
            Assertions.assertSame(realCallerCtx, ConnectContext.get());

            // Standalone static variable must also be rejected and leave other sessions unaffected.
            RefreshMTMVInfo standaloneInfo = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(), RefreshMode.COMPLETE, false,
                    ImmutableMap.of(SessionVariable.CLOUD_ENABLE_MULTI_CLUSTER_SYNC_LOAD, "true"));
            AnalysisException standaloneEx = Assertions.assertThrows(AnalysisException.class,
                    () -> standaloneInfo.analyze(realCallerCtx));
            Assertions.assertTrue(
                    standaloneEx.getMessage().contains(SessionVariable.CLOUD_ENABLE_MULTI_CLUSTER_SYNC_LOAD),
                    standaloneEx.getMessage());
            Assertions.assertFalse(SessionVariable.cloudEnableMultiClusterSyncLoad);
            Assertions.assertFalse(VariableMgr.newSessionVariable().cloudEnableMultiClusterSyncLoad);

            // Direct application path also guards against static session variables.
            ConnectContext internalCtx = new ConnectContext();
            internalCtx.setSessionVariable(VariableMgr.newSessionVariable());
            Assertions.assertThrows(AnalysisException.class,
                    () -> MTMVPlanUtil.applyRefreshSessionVariables(internalCtx, null,
                            ImmutableMap.of(SessionVariable.CLOUD_ENABLE_MULTI_CLUSTER_SYNC_LOAD, "true")));
            Assertions.assertFalse(SessionVariable.cloudEnableMultiClusterSyncLoad);
        } finally {
            SessionVariable.cloudEnableMultiClusterSyncLoad = origSyncLoad;
            ConnectContext.remove();
        }
    }

    @Test
    public void testAnalyzeResultAffectingSessionVarRejected() throws Exception {
        setupMvLookup(completeMtmv);
        ConnectContext realCallerCtx = new ConnectContext();
        realCallerCtx.setEnv(env);
        realCallerCtx.setThreadLocalInfo();
        String origTimeZone = realCallerCtx.getSessionVariable().getTimeZone();
        try {
            // Both affectQueryResultInExecution and affectQueryResultInPlan variables must be rejected.
            String[][] rejectedPairs = new String[][] {
                    {SessionVariable.TIME_ZONE, "+02:00"},
                    {SessionVariable.SQL_MODE, "PIPES_AS_CONCAT"},
                    {SessionVariable.SQL_SELECT_LIMIT, "1"},
                    {SessionVariable.SKIP_DELETE_SIGN, "true"},
                    {SessionVariable.SKIP_DELETE_PREDICATE, "true"},
                    {SessionVariable.ENABLE_STRICT_CAST, "true"},
                    {SessionVariable.ENABLE_MOR_VALUE_PREDICATE_PUSHDOWN_TABLES, "*"}
            };
            for (String[] pair : rejectedPairs) {
                RefreshMTMVInfo info = new RefreshMTMVInfo(
                        new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                        ImmutableList.of(), RefreshMode.COMPLETE, false,
                        ImmutableMap.of(pair[0], pair[1]));
                AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                        () -> info.analyze(realCallerCtx),
                        "Expected rejection for result-affecting variable: " + pair[0]);
                Assertions.assertTrue(ex.getMessage().contains("Result-affecting session variable '" + pair[0] + "'"),
                        ex.getMessage());
                Assertions.assertSame(realCallerCtx, ConnectContext.get());
            }

            // Mixed hint with a valid tuning var + result-affecting var fails before mutating anything.
            java.util.Map<String, String> mixedVars = Maps.newLinkedHashMap();
            mixedVars.put("query_timeout", "60");
            mixedVars.put(SessionVariable.TIME_ZONE, "+02:00");
            RefreshMTMVInfo mixedInfo = new RefreshMTMVInfo(
                    new TableNameInfo(ImmutableList.of("internal", "db1", "mv1")),
                    ImmutableList.of(), RefreshMode.COMPLETE, false, mixedVars);
            AnalysisException mixedEx = Assertions.assertThrows(AnalysisException.class,
                    () -> mixedInfo.analyze(realCallerCtx));
            Assertions.assertTrue(mixedEx.getMessage().contains(SessionVariable.TIME_ZONE), mixedEx.getMessage());
            Assertions.assertEquals(origTimeZone, realCallerCtx.getSessionVariable().getTimeZone());
            Assertions.assertSame(realCallerCtx, ConnectContext.get());

            // Direct application path also guards against result-affecting variables.
            ConnectContext internalCtx = new ConnectContext();
            internalCtx.setSessionVariable(VariableMgr.newSessionVariable());
            int origInternalTimeout = internalCtx.getSessionVariable().getQueryTimeoutS();
            Assertions.assertThrows(AnalysisException.class,
                    () -> MTMVPlanUtil.applyRefreshSessionVariables(internalCtx, null, mixedVars));
            Assertions.assertEquals(origInternalTimeout, internalCtx.getSessionVariable().getQueryTimeoutS());
        } finally {
            ConnectContext.remove();
        }
    }
}
