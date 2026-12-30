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

package org.apache.doris.mtmv;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.mtmv.MTMVJob;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.job.extensions.mtmv.MTMVTask.MTMVTaskTriggerMode;
import org.apache.doris.job.extensions.mtmv.MTMVTaskContext;
import org.apache.doris.mysql.authenticate.ldap.LdapManager;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.analysis.CollectRelation;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CurrentUser;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SessionUser;
import org.apache.doris.nereids.trees.expressions.functions.scalar.User;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo.RefreshMode;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalCheckPolicy;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.tablefunction.ExternalSearchTableValuedFunction;
import org.apache.doris.tablefunction.MvInfosTableValuedFunction;
import org.apache.doris.thrift.TRow;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class MTMVOwnerTest {

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    @Test
    public void testOwnerSerializationAndLegacyFallback() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        MTMV mtmv = new MTMV();
        mtmv.setId(1L);
        mtmv.setMvPartitionInfo(new MTMVPartitionInfo());
        mtmv.setRefreshSnapshot(new MTMVRefreshSnapshot());
        mtmv.setBaseIndexId(1L);
        mtmv.setIndexMeta(1L, "mv1", Lists.newArrayList(new Column("k1", PrimitiveType.INT, true)),
                0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        mtmv.setPartitionInfo(new SinglePartitionInfo());
        Deencapsulation.setField(mtmv, "owner", alice);
        String json = GsonUtils.GSON.toJson(mtmv);

        MTMV restored = GsonUtils.GSON.fromJson(json, MTMV.class);
        Assertions.assertEquals(alice, restored.getOwner());
        Assertions.assertEquals(Boolean.TRUE, Deencapsulation.getField(restored.getOwner(), "isAnalyzed"));

        // Simulate a legacy image written before the "own" field existed.
        JsonObject legacyObj = JsonParser.parseString(json).getAsJsonObject();
        legacyObj.remove("own");
        MTMV legacy = GsonUtils.GSON.fromJson(legacyObj, MTMV.class);
        Assertions.assertEquals(UserIdentity.ADMIN, legacy.getOwner());
    }

    @Test
    public void testCreateMTMVContextUsesOwnerAndAllowsAdminOverride() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        MTMV mtmv = new MTMV();
        Deencapsulation.setField(mtmv, "owner", alice);
        mtmv.setMvProperties(Maps.newHashMap());
        Deencapsulation.setField(mtmv, "sessionVariables", Maps.newHashMap());

        ConnectContext refreshCtx = MTMVPlanUtil.createMTMVContext(
                mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK);
        Assertions.assertEquals(alice, refreshCtx.getCurrentUserIdentity());
        Assertions.assertEquals("alice", refreshCtx.getQualifiedUser());

        ConnectContext adminCtx = MTMVPlanUtil.createMTMVContext(
                mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK, UserIdentity.ADMIN);
        Assertions.assertEquals(UserIdentity.ADMIN, adminCtx.getCurrentUserIdentity());

        ConnectContext syncMvCtx = MTMVPlanUtil.createBasicMvContext(
                null, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE, Collections.emptyMap(),
                UserIdentity.ADMIN);
        Assertions.assertEquals(UserIdentity.ADMIN, syncMvCtx.getCurrentUserIdentity());
    }

    @Test
    public void testCheckOwnerExistsLocalAndLdap() throws Exception {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        Auth originalAuth = Env.getCurrentEnv().getAuth();
        Auth mockAuth = Mockito.mock(Auth.class);
        LdapManager mockLdap = Mockito.mock(LdapManager.class);
        Mockito.when(mockAuth.getLdapManager()).thenReturn(mockLdap);
        Deencapsulation.setField(Env.getCurrentEnv(), "auth", mockAuth);
        try {
            // Local user exists.
            Mockito.when(mockAuth.doesUserExist(alice)).thenReturn(true);
            MTMVPlanUtil.checkOwnerExists(alice);

            // Local user dropped and LDAP disabled -> fail.
            Mockito.when(mockAuth.doesUserExist(alice)).thenReturn(false);
            Mockito.when(mockAuth.isLdapAuthEnabled()).thenReturn(false);
            UserException ex = Assertions.assertThrows(UserException.class,
                    () -> MTMVPlanUtil.checkOwnerExists(alice));
            Assertions.assertTrue(ex.getMessage().contains("alice"));

            // Pure LDAP user when LDAP is enabled -> pass.
            Mockito.when(mockAuth.isLdapAuthEnabled()).thenReturn(true);
            Mockito.when(mockLdap.doesUserExist("alice")).thenReturn(true);
            MTMVPlanUtil.checkOwnerExists(alice);
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "auth", originalAuth);
        }
    }

    @Test
    public void testAlterWorkloadGroupValidatesAgainstOwnerNotCaller() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        AccessControllerManager originalAccess = Env.getCurrentEnv().getAccessManager();
        AccessControllerManager mockAccess = Mockito.mock(AccessControllerManager.class);
        EditLog originalEditLog = Env.getCurrentEnv().getEditLog();
        EditLog mockEditLog = Mockito.mock(EditLog.class);
        EditLog.EditLogItem mockEditLogItem = Mockito.mock(EditLog.EditLogItem.class);
        Mockito.when(mockEditLog.submitEdit(Mockito.anyShort(), Mockito.any())).thenReturn(mockEditLogItem);
        Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", mockAccess);
        Deencapsulation.setField(Env.getCurrentEnv(), "editLog", mockEditLog);
        try {
            // Caller is ADMIN, but owner (alice) lacks USAGE on wg_restricted.
            ConnectContext adminCtx = new ConnectContext();
            adminCtx.setCurrentUserIdentity(UserIdentity.ADMIN);
            adminCtx.setThreadLocalInfo();

            MTMV mtmv = new MTMV();
            Deencapsulation.setField(mtmv, "owner", alice);
            mtmv.setMvProperties(Maps.newHashMap());
            ReentrantReadWriteLock mvRwLock = Deencapsulation.getField(mtmv, "mvRwLock");

            Mockito.when(mockAccess.checkWorkloadGroupPriv(alice, "wg_restricted", PrivPredicate.USAGE))
                    .thenAnswer(invocation -> {
                        // Directory/privilege lookup must not run while holding the MV write lock,
                        // and must run under a clean owner-only ConnectContext (not the caller's session).
                        Assertions.assertFalse(mvRwLock.isWriteLockedByCurrentThread());
                        Assertions.assertNotNull(ConnectContext.get());
                        Assertions.assertNotSame(adminCtx, ConnectContext.get());
                        Assertions.assertEquals(alice, ConnectContext.get().getCurrentUserIdentity());
                        return false;
                    });
            Mockito.when(mockAccess.checkWorkloadGroupPriv(alice, "wg_allowed", PrivPredicate.USAGE))
                    .thenAnswer(invocation -> {
                        Assertions.assertFalse(mvRwLock.isWriteLockedByCurrentThread());
                        Assertions.assertNotNull(ConnectContext.get());
                        Assertions.assertNotSame(adminCtx, ConnectContext.get());
                        Assertions.assertEquals(alice, ConnectContext.get().getCurrentUserIdentity());
                        return true;
                    });

            Map<String, String> deniedProps = Maps.newHashMap();
            deniedProps.put(PropertyAnalyzer.PROPERTIES_WORKLOAD_GROUP, "wg_restricted");
            AlterMTMV alterDenied = new AlterMTMV(new TableNameInfo("db", "mv"), MTMVAlterOpType.ALTER_PROPERTY);
            alterDenied.setMvProperties(deniedProps);

            Assertions.assertThrows(AnalysisException.class, () -> mtmv.alterMvProperties(alterDenied, false));
            Assertions.assertSame(adminCtx, ConnectContext.get());
            Assertions.assertFalse(mtmv.getWorkloadGroup().isPresent());
            Mockito.verify(mockAccess).checkWorkloadGroupPriv(alice, "wg_restricted", PrivPredicate.USAGE);

            // Allowed workload group also passes through mtmv.alterMvProperties using the owner overload.
            Map<String, String> allowedProps = Maps.newHashMap();
            allowedProps.put(PropertyAnalyzer.PROPERTIES_WORKLOAD_GROUP, "wg_allowed");
            AlterMTMV alterAllowed = new AlterMTMV(new TableNameInfo("db", "mv"), MTMVAlterOpType.ALTER_PROPERTY);
            alterAllowed.setMvProperties(allowedProps);

            mtmv.alterMvProperties(alterAllowed, false);
            Assertions.assertSame(adminCtx, ConnectContext.get());
            Assertions.assertEquals("wg_allowed", mtmv.getWorkloadGroup().orElse(null));
            Mockito.verify(mockAccess).checkWorkloadGroupPriv(alice, "wg_allowed", PrivPredicate.USAGE);
        } finally {
            ConnectContext.remove();
            Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", originalAccess);
            Deencapsulation.setField(Env.getCurrentEnv(), "editLog", originalEditLog);
        }
    }

    @Test
    public void testMvInfosAndJobsSchemasExposeOwnerAndUser() throws Exception {
        MvInfosTableValuedFunction tvf = new MvInfosTableValuedFunction(Collections.singletonMap("database", "db1"));
        List<Column> mvInfoCols = tvf.getTableColumns();
        Assertions.assertEquals("Owner", mvInfoCols.get(mvInfoCols.size() - 1).getName());

        Assertions.assertEquals("User", MTMVJob.SCHEMA.get(MTMVJob.SCHEMA.size() - 1).getName());

        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        MTMVJob job = new MTMVJob(1L, 2L);
        job.setJobId(2L);
        job.setJobName("inner_mtmv_2");
        job.setJobStatus(JobStatus.RUNNING);
        job.setCreateTimeMs(System.currentTimeMillis());
        JobExecutionConfiguration config = new JobExecutionConfiguration();
        config.setExecuteType(JobExecuteType.MANUAL);
        job.setJobConfig(config);
        job.setCreateUser(alice);

        TRow rowWithOwner = job.getTvfInfo();
        Assertions.assertEquals(MTMVJob.SCHEMA.size(), rowWithOwner.getColumnValueSize());
        Assertions.assertEquals("alice",
                rowWithOwner.getColumnValue().get(MTMVJob.SCHEMA.size() - 1).getStringVal());

        // Legacy job with null createUser falls back to admin.
        job.setCreateUser(null);
        TRow rowLegacy = job.getTvfInfo();
        Assertions.assertEquals(UserIdentity.ADMIN.getQualifiedUser(),
                rowLegacy.getColumnValue().get(MTMVJob.SCHEMA.size() - 1).getStringVal());
    }

    @Test
    public void testDroppedOwnerCapturesSchemaVersionBeforeFailing() {
        UserIdentity dropped = UserIdentity.createAnalyzedUserIdentWithIp("dropped_user", "%");
        Auth originalAuth = Env.getCurrentEnv().getAuth();
        Auth mockAuth = Mockito.mock(Auth.class);
        Mockito.when(mockAuth.doesUserExist(dropped)).thenReturn(false);
        Mockito.when(mockAuth.isLdapAuthEnabled()).thenReturn(false);
        Deencapsulation.setField(Env.getCurrentEnv(), "auth", mockAuth);
        try {
            MTMV mtmv = new MTMV();
            mtmv.setId(10L);
            Deencapsulation.setField(mtmv, "owner", dropped);
            Deencapsulation.setField(mtmv, "schemaChangeVersion", 7L);

            MTMVTaskContext taskContext = MTMVTaskContext.of(
                    MTMVTaskTriggerMode.MANUAL, Lists.newArrayList(), RefreshMode.COMPLETE, false, null);
            MTMVTask task = new MTMVTask(mtmv, null, taskContext);
            task.setStatus(TaskStatus.RUNNING);
            Assertions.assertThrows(JobException.class, task::run);
            Assertions.assertEquals(7L, task.getMtmvSchemaChangeVersion());
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "auth", originalAuth);
        }
    }

    @Test
    public void testMissingCreatePrivilegeFailsBeforeMarkingPartitionsForRebuild() throws Exception {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        Auth originalAuth = Env.getCurrentEnv().getAuth();
        AccessControllerManager originalAccess = Env.getCurrentEnv().getAccessManager();
        Auth mockAuth = Mockito.mock(Auth.class);
        AccessControllerManager mockAccess = Mockito.mock(AccessControllerManager.class);
        Mockito.when(mockAuth.doesUserExist(alice)).thenReturn(true);
        Mockito.when(mockAccess.checkWorkloadGroupPriv(
                Mockito.any(ConnectContext.class), Mockito.anyString(), Mockito.eq(PrivPredicate.USAGE)))
                .thenReturn(true);
        Mockito.when(mockAccess.checkWorkloadGroupPriv(
                Mockito.any(UserIdentity.class), Mockito.anyString(), Mockito.eq(PrivPredicate.USAGE)))
                .thenReturn(true);
        Mockito.when(mockAccess.checkTblPriv(Mockito.any(ConnectContext.class),
                Mockito.eq(InternalCatalog.INTERNAL_CATALOG_NAME),
                Mockito.eq("db1"), Mockito.eq("mv1"), Mockito.eq(PrivPredicate.CREATE)))
                .thenReturn(false);
        Deencapsulation.setField(Env.getCurrentEnv(), "auth", mockAuth);
        Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", mockAccess);
        try {
            MTMV mtmv = Mockito.mock(MTMV.class);
            Mockito.when(mtmv.getId()).thenReturn(20L);
            Mockito.when(mtmv.getOwner()).thenReturn(alice);
            Mockito.when(mtmv.getQualifiedDbName()).thenReturn("db1");
            Mockito.when(mtmv.getName()).thenReturn("mv1");
            Mockito.when(mtmv.getQuerySql()).thenReturn("SELECT 1");
            Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus());
            Mockito.when(mtmv.getSessionVariables()).thenReturn(Collections.emptyMap());
            Mockito.when(mtmv.getWorkloadGroup()).thenReturn(java.util.Optional.empty());
            Mockito.when(mtmv.getComputeGroup()).thenReturn(java.util.Optional.empty());
            Mockito.when(mtmv.getMvProperties()).thenReturn(Collections.emptyMap());
            Mockito.when(mtmv.getSchemaChangeVersion()).thenReturn(3L);
            Mockito.when(mtmv.isIvm()).thenReturn(true);

            MTMVTaskContext taskContext = MTMVTaskContext.of(
                    MTMVTaskTriggerMode.MANUAL, Lists.newArrayList(), RefreshMode.COMPLETE, false, null);
            MTMVTask task = new MTMVTask(mtmv, null, taskContext);
            task.setStatus(TaskStatus.RUNNING);
            try (MockedStatic<MTMVPlanUtil> planUtilMock = Mockito.mockStatic(
                    MTMVPlanUtil.class, Mockito.CALLS_REAL_METHODS)) {
                planUtilMock.when(() -> MTMVPlanUtil.getBaseTableFromQuery(Mockito.anyString(), Mockito.any()))
                        .thenReturn(new MTMVPlanUtil.QueryAnalysisResult(
                                Collections.emptySet(), Collections.emptySet(), false));
                JobException ex = Assertions.assertThrows(JobException.class, task::run);
                Assertions.assertTrue(ex.getMessage().contains("Create_priv"),
                        "Expected CREATE denial, got: " + ex.getMessage());
            }
            Mockito.verify(mockAccess).checkTblPriv(Mockito.any(ConnectContext.class),
                    Mockito.eq(InternalCatalog.INTERNAL_CATALOG_NAME),
                    Mockito.eq("db1"), Mockito.eq("mv1"), Mockito.eq(PrivPredicate.CREATE));
            Mockito.verify(mtmv, Mockito.never()).markPartitionsForRebuild(Mockito.anySet());
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "auth", originalAuth);
            Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", originalAccess);
        }
    }

    @Test
    public void testOwnerRefreshAllowsSelectiveExternalPartitionPreload() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setCurrentUserIdentity(alice);
        ctx.setThreadLocalInfo();
        try (StatementContext stmtCtx = new StatementContext(ctx, null)) {
            stmtCtx.setMtmvRefreshTargetId(42L);
            List<String> nameParts = Lists.newArrayList("hive_ctl", "db1", "t_part");
            PluginDrivenExternalTable externalTable = Mockito.mock(PluginDrivenExternalTable.class);
            stmtCtx.getTables().put(nameParts, externalTable);

            RelationId relationId = new RelationId(7);
            UnboundRelation relation = new UnboundRelation(relationId, nameParts);
            LogicalCheckPolicy<UnboundRelation> checkPolicy = new LogicalCheckPolicy<>(relation);

            CascadesContext cascadesContext = Mockito.mock(CascadesContext.class);
            Mockito.when(cascadesContext.getConnectContext()).thenReturn(ctx);
            Mockito.when(cascadesContext.getStatementContext()).thenReturn(stmtCtx);

            CollectRelation collector = new CollectRelation(false);
            Boolean transparent = Deencapsulation.invoke(
                    collector, "isTransparentFilterChild", cascadesContext, checkPolicy, relation);
            Assertions.assertTrue(transparent);
            Map<RelationId, UserIdentity> registered = Deencapsulation.getField(stmtCtx, "systemPartitionFilterUsers");
            Assertions.assertEquals(alice, registered.get(relationId));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testInternalMvRefreshRejectsTargetIdMismatch() {
        ConnectContext ctx = new ConnectContext();
        ctx.getState().setInternal(true);
        ctx.getSessionVariable().allowModifyMaterializedViewData = true;
        try (StatementContext stmtCtx = new StatementContext(ctx, null)) {
            ctx.setStatementContext(stmtCtx);
            stmtCtx.setMtmvRefreshTargetId(100L);

            MTMV matchingMv = Mockito.mock(MTMV.class);
            Mockito.when(matchingMv.getId()).thenReturn(100L);
            Mockito.when(matchingMv.getName()).thenReturn("mv_a");
            Assertions.assertTrue(InsertIntoTableCommand.resolveInternalMvRefreshTarget(ctx, matchingMv));

            MTMV swappedMv = Mockito.mock(MTMV.class);
            Mockito.when(swappedMv.getId()).thenReturn(200L);
            Mockito.when(swappedMv.getName()).thenReturn("mv_b");
            AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                    () -> InsertIntoTableCommand.resolveInternalMvRefreshTarget(ctx, swappedMv));
            Assertions.assertTrue(ex.getMessage().contains("does not match refresh target id 100"));
        }
    }

    @Test
    public void testFoldConstantRuleOnFEUsesMvCacheOwnerIdentity() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        ConnectContext adminCtx = new ConnectContext();
        adminCtx.setEnv(Env.getCurrentEnv());
        adminCtx.setCurrentUserIdentity(UserIdentity.ADMIN);
        try (StatementContext stmtCtx = new StatementContext(adminCtx, null)) {
            stmtCtx.setMvCacheOwnerIdentity(alice);
            CascadesContext cascadesContext = Mockito.mock(CascadesContext.class);
            Mockito.when(cascadesContext.getConnectContext()).thenReturn(adminCtx);
            Mockito.when(cascadesContext.getStatementContext()).thenReturn(stmtCtx);
            ExpressionRewriteContext rewriteCtx = new ExpressionRewriteContext(cascadesContext);

            Expression foldedCurrentUser = FoldConstantRuleOnFE.evaluate(new CurrentUser(), rewriteCtx);
            Assertions.assertEquals(new VarcharLiteral(alice.toString()), foldedCurrentUser);

            Expression foldedUser = FoldConstantRuleOnFE.evaluate(new User(), rewriteCtx);
            Assertions.assertEquals(
                    new VarcharLiteral(UserIdentity.createAnalyzedUserIdentWithIp("alice", "").toString()),
                    foldedUser);

            Expression foldedSessionUser = FoldConstantRuleOnFE.evaluate(new SessionUser(), rewriteCtx);
            Assertions.assertEquals(
                    new VarcharLiteral(UserIdentity.createAnalyzedUserIdentWithIp("alice", "").toString()),
                    foldedSessionUser);
        }
    }

    @Test
    public void testCreateMTMVInfoRejectsAuthenticatedRoles() {
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("sso_user", "%"));
        ctx.setAuthenticatedRoles(Collections.singleton("session_only_role"));
        CreateMTMVInfo info = Mockito.mock(CreateMTMVInfo.class, Mockito.CALLS_REAL_METHODS);
        AnalysisException ex = Assertions.assertThrows(AnalysisException.class, () -> info.analyze(ctx));
        Assertions.assertTrue(ex.getMessage().contains("session-only integration roles"));
    }

    @Test
    public void testValidateResourceBindingForOwnerChecksRefreshHintsAgainstOwner() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        AccessControllerManager originalAccess = Env.getCurrentEnv().getAccessManager();
        AccessControllerManager mockAccess = Mockito.mock(AccessControllerManager.class);
        // Caller is ADMIN, but owner is alice who lacks USAGE on wg_restricted and ai_restricted.
        Mockito.when(mockAccess.checkWorkloadGroupPriv(
                Mockito.argThat((ConnectContext c) -> c != null && alice.equals(c.getCurrentUserIdentity())),
                Mockito.eq("wg_restricted"), Mockito.eq(PrivPredicate.USAGE))).thenReturn(false);
        Mockito.when(mockAccess.checkWorkloadGroupPriv(
                Mockito.argThat((ConnectContext c) -> c != null && alice.equals(c.getCurrentUserIdentity())),
                Mockito.eq("wg_allowed"), Mockito.eq(PrivPredicate.USAGE))).thenReturn(true);
        Mockito.when(mockAccess.checkWorkloadGroupPriv(
                Mockito.eq(alice), Mockito.eq("wg_allowed"), Mockito.eq(PrivPredicate.USAGE))).thenReturn(true);
        Mockito.when(mockAccess.checkWorkloadGroupPriv(
                Mockito.eq(alice), Mockito.eq("wg_revoked"), Mockito.eq(PrivPredicate.USAGE))).thenReturn(false);
        Mockito.when(mockAccess.checkResourcePriv(
                Mockito.argThat((ConnectContext c) -> c != null && alice.equals(c.getCurrentUserIdentity())),
                Mockito.eq("ai_restricted"), Mockito.eq(PrivPredicate.USAGE))).thenReturn(false);
        Mockito.when(mockAccess.checkResourcePriv(
                Mockito.argThat((ConnectContext c) -> c != null && alice.equals(c.getCurrentUserIdentity())),
                Mockito.eq("ai_allowed"), Mockito.eq(PrivPredicate.USAGE))).thenReturn(true);
        Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", mockAccess);

        ConnectContext adminCaller = new ConnectContext();
        adminCaller.setEnv(Env.getCurrentEnv());
        adminCaller.setCurrentUserIdentity(UserIdentity.ADMIN);
        adminCaller.setThreadLocalInfo();
        try {
            Assertions.assertThrows(AnalysisException.class,
                    () -> MTMVPropertyUtil.validateResourceBindingForOwner(
                            alice, null, null, "SET_VAR(workload_group='wg_restricted')", false, false, true));
            Assertions.assertThrows(AnalysisException.class,
                    () -> MTMVPropertyUtil.validateResourceBindingForOwner(
                            alice, null, null, "SET_VAR(default_ai_resource='ai_restricted')", false, false, true));
            Assertions.assertDoesNotThrow(() -> MTMVPropertyUtil.validateResourceBindingForOwner(
                    alice, null, null, "SET_VAR(workload_group='wg_allowed', default_ai_resource='ai_allowed')",
                    false, false, true));
            // Untouched MV workload_group 'wg_revoked' shadowed by refresh_hints 'wg_allowed' must not
            // reject an unrelated tuning-hint ALTER (validateWorkloadGroup=false), while explicitly
            // altering workload_group to 'wg_revoked' (validateWorkloadGroup=true) must still fail.
            Assertions.assertDoesNotThrow(() -> MTMVPropertyUtil.validateResourceBindingForOwner(
                    alice, null, "wg_revoked",
                    "SET_VAR(workload_group='wg_allowed', parallel_pipeline_task_num=4)",
                    false, false, true));
            Assertions.assertThrows(AnalysisException.class,
                    () -> MTMVPropertyUtil.validateResourceBindingForOwner(
                            alice, null, "wg_revoked",
                            "SET_VAR(workload_group='wg_allowed')",
                            false, true, false));
            Assertions.assertSame(adminCaller, ConnectContext.get());
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", originalAccess);
            ConnectContext.remove();
        }
    }

    @Test
    public void testCreateMTMVRefreshContextWithAdminAppliesRefreshHintsAndOverrides() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getOwner()).thenReturn(alice);
        Mockito.when(mtmv.getSessionVariables()).thenReturn(Collections.emptyMap());
        Mockito.when(mtmv.getWorkloadGroup()).thenReturn(java.util.Optional.empty());
        Mockito.when(mtmv.getRefreshHints()).thenReturn(
                MTMVRefreshHints.parse("SET_VAR(default_ai_resource='mv_ai', parallel_pipeline_task_num=2)"));

        Map<String, String> explicitVars = Maps.newLinkedHashMap();
        explicitVars.put("parallel_pipeline_task_num", "6");

        ConnectContext adminCtx = MTMVPlanUtil.createMTMVRefreshContext(
                mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK, explicitVars, UserIdentity.ADMIN);
        try {
            Assertions.assertEquals(UserIdentity.ADMIN, adminCtx.getCurrentUserIdentity());
            Assertions.assertEquals("mv_ai", adminCtx.getSessionVariable().defaultAIResource);
            Assertions.assertEquals(6, adminCtx.getSessionVariable().parallelPipelineTaskNum);
            Assertions.assertFalse(adminCtx.getSessionVariable().isEnableMaterializedViewRewrite());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testMTMVCacheFromRestoresContextOnParseFailureAndNullCaller() {
        ConnectContext callerCtx = new ConnectContext();
        callerCtx.setEnv(Env.getCurrentEnv());
        callerCtx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("alice", "%"));
        callerCtx.setThreadLocalInfo();

        ConnectContext cacheCtx = new ConnectContext();
        cacheCtx.setEnv(Env.getCurrentEnv());
        cacheCtx.setCurrentUserIdentity(UserIdentity.ADMIN);
        cacheCtx.setThreadLocalInfo();

        Assertions.assertThrows(RuntimeException.class,
                () -> MTMVCache.from("SELECT FROM INVALID SYNTAX", cacheCtx, true, false, callerCtx, false,
                        callerCtx.getCurrentUserIdentity()));
        Assertions.assertSame(callerCtx, ConnectContext.get());
        Assertions.assertFalse(cacheCtx.getStatementContext().isForceRecordTmpPlan());

        // When caller context is null, thread-local must be removed rather than leaking ADMIN.
        cacheCtx.setThreadLocalInfo();
        Assertions.assertThrows(RuntimeException.class,
                () -> MTMVCache.from("SELECT FROM INVALID SYNTAX", cacheCtx, true, false, null, false,
                        callerCtx.getCurrentUserIdentity()));
        Assertions.assertNull(ConnectContext.get());
        Assertions.assertFalse(cacheCtx.getStatementContext().isForceRecordTmpPlan());
    }

    @Test
    public void testCreateRewriteCacheReadsCallerCloudClusterBeforeSwitchingContext() throws Exception {
        boolean originalCloudMode = Config.isCloudMode();
        String originalCloudUniqueId = Config.cloud_unique_id;
        Config.cloud_unique_id = "test_cloud_unique_id";
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");

        ConnectContext callerCtx = Mockito.spy(new ConnectContext());
        callerCtx.setEnv(Env.getCurrentEnv());
        callerCtx.setCurrentUserIdentity(alice);
        callerCtx.setThreadLocalInfo();

        // Assert ConnectContext.get() is still callerCtx when getCloudCluster(false) runs.
        Mockito.doAnswer(inv -> {
            Assertions.assertSame(callerCtx, ConnectContext.get());
            return "cg_caller";
        }).when(callerCtx).getCloudCluster(false);

        MTMV mtmv = new MTMV();
        Deencapsulation.setField(mtmv, "name", "mv_cloud_cache");
        Deencapsulation.setField(mtmv, "querySql", "SELECT 1");
        Deencapsulation.setField(mtmv, "owner", alice);
        Deencapsulation.setField(mtmv, "sessionVariables", Collections.emptyMap());
        Deencapsulation.setField(mtmv, "mvProperties", Collections.emptyMap());

        MTMVCache fakeCache = Mockito.mock(MTMVCache.class);
        try (MockedStatic<MTMVCache> cacheMock = Mockito.mockStatic(MTMVCache.class)) {
            cacheMock.when(() -> MTMVCache.from(
                    Mockito.eq("SELECT 1"),
                    Mockito.argThat((ConnectContext c) -> c != null
                            && UserIdentity.ADMIN.equals(c.getCurrentUserIdentity())
                            && "cg_caller".equals(c.getSessionVariable().getCloudCluster())),
                    Mockito.eq(true), Mockito.eq(false), Mockito.same(callerCtx),
                    Mockito.eq(true), Mockito.eq(alice)))
                    .thenReturn(fakeCache);
            MTMVCache result = Deencapsulation.invoke(mtmv, "createRewriteCache", callerCtx, false, true);
            Assertions.assertSame(fakeCache, result);
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
            Assertions.assertEquals(originalCloudMode, Config.isCloudMode());
            ConnectContext.remove();
        }
    }

    @Test
    public void testExternalSearchTvfSkipsDataPoliciesDuringMtmvRefreshAndCache() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setCurrentUserIdentity(alice);
        ctx.setThreadLocalInfo();

        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        try (StatementContext stmtCtx = new StatementContext(ctx, null)) {
            ctx.setStatementContext(stmtCtx);
            // During MTMV refresh (mtmvRefreshTargetId != -1), refuseDataPolicies must return immediately
            // without touching table.getDatabase() or AccessControllerManager.
            stmtCtx.setMtmvRefreshTargetId(99L);
            Assertions.assertDoesNotThrow(() -> Deencapsulation.invoke(
                    ExternalSearchTableValuedFunction.class, "refuseDataPolicies",
                    "es_ctl", table, Collections.singleton("c1"), "search", "t1"));

            // During MTMV rewrite cache build (isForceRecordTmpPlan == true), also skipped.
            stmtCtx.setMtmvRefreshTargetId(-1L);
            stmtCtx.setForceRecordTmpPlan(true);
            Assertions.assertDoesNotThrow(() -> Deencapsulation.invoke(
                    ExternalSearchTableValuedFunction.class, "refuseDataPolicies",
                    "es_ctl", table, Collections.singleton("c1"), "search", "t1"));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testFunctionRegistryFindUdfBuilderUsesMvCacheOwnerIdentity() {
        UserIdentity alice = UserIdentity.createAnalyzedUserIdentWithIp("alice", "%");
        AccessControllerManager originalAccess = Env.getCurrentEnv().getAccessManager();
        AccessControllerManager mockAccess = Mockito.mock(AccessControllerManager.class);
        // ADMIN has DB SELECT on db1, but MV owner alice does not.
        Mockito.when(mockAccess.checkDbPriv(
                Mockito.any(ConnectContext.class), Mockito.eq(InternalCatalog.INTERNAL_CATALOG_NAME),
                Mockito.eq("db1"), Mockito.eq(PrivPredicate.SELECT))).thenReturn(true);
        Mockito.when(mockAccess.checkDbPriv(
                Mockito.eq(alice), Mockito.eq(InternalCatalog.INTERNAL_CATALOG_NAME),
                Mockito.eq("db1"), Mockito.eq(PrivPredicate.SELECT))).thenReturn(false);
        Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", mockAccess);

        ConnectContext adminCtx = new ConnectContext();
        adminCtx.setEnv(Env.getCurrentEnv());
        adminCtx.setCurrentUserIdentity(UserIdentity.ADMIN);
        adminCtx.setThreadLocalInfo();
        try (StatementContext stmtCtx = new StatementContext(adminCtx, null)) {
            adminCtx.setStatementContext(stmtCtx);
            stmtCtx.setMvCacheOwnerIdentity(alice);
            FunctionRegistry registry = new FunctionRegistry();
            registry.findUdfBuilder("db1", "my_alias_fn");
            Mockito.verify(mockAccess).checkDbPriv(
                    Mockito.eq(alice), Mockito.eq(InternalCatalog.INTERNAL_CATALOG_NAME),
                    Mockito.eq("db1"), Mockito.eq(PrivPredicate.SELECT));
            Mockito.verify(mockAccess, Mockito.never()).checkDbPriv(
                    Mockito.any(ConnectContext.class), Mockito.eq(InternalCatalog.INTERNAL_CATALOG_NAME),
                    Mockito.eq("db1"), Mockito.eq(PrivPredicate.SELECT));
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "accessManager", originalAccess);
            ConnectContext.remove();
        }
    }
}
