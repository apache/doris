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
import org.apache.doris.authorization.RowFilterSpec;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.mtmv.MTMVJob;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.job.extensions.mtmv.MTMVTask.MTMVTaskTriggerMode;
import org.apache.doris.job.extensions.mtmv.MTMVTaskContext;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVRefreshState;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mysql.authenticate.ldap.LdapManager;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo.RefreshMode;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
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
import org.mockito.Mockito;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
                        // and caller ConnectContext must be detached so session-only roles are not used.
                        Assertions.assertFalse(mvRwLock.isWriteLockedByCurrentThread());
                        Assertions.assertNull(ConnectContext.get());
                        return false;
                    });
            Mockito.when(mockAccess.checkWorkloadGroupPriv(alice, "wg_allowed", PrivPredicate.USAGE))
                    .thenAnswer(invocation -> {
                        Assertions.assertFalse(mvRwLock.isWriteLockedByCurrentThread());
                        Assertions.assertNull(ConnectContext.get());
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
    public void testPolicySnapshotShortRawAndLongHashedSignature() {
        MTMVPolicySignature shortSnap = new MTMVPolicySignature();
        shortSnap.recordTablePolicy(null, "internal", "db1", "t1",
                Collections.singletonList(RowFilterSpec.restrictive("1", "id > 1")),
                Collections.emptyMap(),
                Collections.singleton("id"));
        String shortSig = shortSnap.toSignature();
        Assertions.assertTrue(shortSig.startsWith("v1:"), "Expected readable v1 signature, got: " + shortSig);
        Assertions.assertTrue(shortSig.contains("id > 1"));

        // Length-delimited encoding prevents delimiter/comment collision between a row filter and a real mask.
        MTMVPolicySignature commentFilterSnap = new MTMVPolicySignature();
        commentFilterSnap.recordTablePolicy(null, "internal", "db1", "t1",
                Collections.singletonList(RowFilterSpec.restrictive("1", "id > 1 -- ;M:phone=mask(phone)")),
                Collections.emptyMap(),
                Collections.singleton("id"));
        MTMVPolicySignature realMaskSnap = new MTMVPolicySignature();
        realMaskSnap.recordTablePolicy(null, "internal", "db1", "t1",
                Collections.singletonList(RowFilterSpec.restrictive("1", "id > 1 -- ")),
                Collections.singletonMap("phone", "mask(phone)"),
                Collections.singleton("id"));
        Assertions.assertNotEquals(commentFilterSnap.toSignature(), realMaskSnap.toSignature());

        // Repeated scans of the same table (self-join) with differing policies produce MIXED.
        MTMVPolicySignature selfJoinDrift = new MTMVPolicySignature();
        selfJoinDrift.recordTablePolicy(null, "internal", "db1", "t1",
                Collections.singletonList(RowFilterSpec.restrictive("1", "id > 1")),
                Collections.emptyMap(), Collections.singleton("id"));
        selfJoinDrift.recordTablePolicy(null, "internal", "db1", "t1",
                Collections.emptyList(), Collections.emptyMap(), Collections.emptySet());
        Assertions.assertEquals(MTMVPolicySignature.MIXED_SIGNATURE, selfJoinDrift.toSignature());

        // Policies referencing system variables are marked non-reusable.
        MTMVPolicySignature sysVarSnap = new MTMVPolicySignature();
        sysVarSnap.recordTablePolicy(null, "internal", "db1", "t1",
                Collections.singletonList(RowFilterSpec.restrictive("1", "id > @@global.max_allowed_packet")),
                Collections.emptyMap(), Collections.singleton("id"));
        sysVarSnap.markNonReusable();
        Assertions.assertFalse(sysVarSnap.isEmpty());
        Assertions.assertEquals(MTMVPolicySignature.NON_REUSABLE_SIGNATURE, sysVarSnap.toSignature());

        StringBuilder longExpr = new StringBuilder("id IN (");
        for (int i = 0; i < 100; i++) {
            if (i > 0) {
                longExpr.append(',');
            }
            longExpr.append(i);
        }
        longExpr.append(')');
        MTMVPolicySignature longSnap = new MTMVPolicySignature();
        longSnap.recordTablePolicy(null, "internal", "db1", "t1",
                Collections.singletonList(RowFilterSpec.restrictive("2", longExpr.toString())),
                Collections.emptyMap(),
                Collections.singleton("id"));
        String longSig = longSnap.toSignature();
        Assertions.assertTrue(longSig.startsWith("sha256:"), "Expected sha256 signature, got: " + longSig);
        Assertions.assertEquals("sha256:".length() + 64, longSig.length());
    }

    @Test
    public void testMaterializedPolicySignaturePersistsAndGatesMixedState() {
        MTMV mtmv = new MTMV();
        mtmv.setId(1L);
        mtmv.setMvPartitionInfo(new MTMVPartitionInfo());
        mtmv.setRefreshSnapshot(new MTMVRefreshSnapshot());
        mtmv.setBaseIndexId(1L);
        mtmv.setIndexMeta(1L, "mv1", Lists.newArrayList(new Column("k1", PrimitiveType.INT, true)),
                0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        mtmv.setPartitionInfo(new SinglePartitionInfo());
        MTMVStatus status = new MTMVStatus(MTMVRefreshState.SUCCESS);
        status.setState(MTMVState.NORMAL);
        mtmv.setStatus(status);

        Assertions.assertTrue(mtmv.canBeCandidate());
        Assertions.assertEquals("", mtmv.getMaterializedPolicySignature());
        Assertions.assertTrue(mtmv.isPolicySignatureMatched(""));

        BaseTableInfo baseTable = new BaseTableInfo(new TableNameInfo("db1", "t1"));
        Map<BaseTableInfo, Set<String>> policyCols = new LinkedHashMap<>();
        policyCols.put(baseTable, new LinkedHashSet<>(Collections.singletonList("secret_col")));
        String sig1 = "v1:`internal`.`db1`.`t1`[R:secret_col > 1]";
        Deencapsulation.setField(mtmv, "materializedPolicySignature", sig1);
        Deencapsulation.setField(mtmv, "materializedPolicyColumns", policyCols);

        // Uniform policy signature stays eligible for owner transparent rewrite.
        Assertions.assertTrue(mtmv.canBeCandidate());
        Assertions.assertTrue(mtmv.isPolicySignatureMatched(sig1));
        Assertions.assertFalse(mtmv.isPolicySignatureMatched(""));
        Assertions.assertTrue(mtmv.policyReferencesAnyColumn(baseTable, Collections.singleton("SECRET_COL")));
        Assertions.assertFalse(mtmv.policyReferencesAnyColumn(baseTable, Collections.singleton("other_col")));

        String json = GsonUtils.GSON.toJson(mtmv);
        MTMV restored = GsonUtils.GSON.fromJson(json, MTMV.class);
        Assertions.assertEquals(sig1, restored.getMaterializedPolicySignature());
        Assertions.assertTrue(restored.canBeCandidate());
        Assertions.assertTrue(restored.policyReferencesAnyColumn(baseTable, Collections.singleton("secret_col")));

        // MIXED and NON_REUSABLE policy signatures both disable transparent rewrite.
        Deencapsulation.setField(mtmv, "materializedPolicySignature", MTMVPolicySignature.MIXED_SIGNATURE);
        Assertions.assertFalse(mtmv.canBeCandidate());
        Assertions.assertFalse(mtmv.isPolicySignatureMatched(sig1));
        Assertions.assertFalse(mtmv.isPolicySignatureMatched(""));

        Deencapsulation.setField(mtmv, "materializedPolicySignature", MTMVPolicySignature.NON_REUSABLE_SIGNATURE);
        Assertions.assertFalse(mtmv.canBeCandidate());
        Assertions.assertFalse(mtmv.isPolicySignatureMatched(MTMVPolicySignature.NON_REUSABLE_SIGNATURE));

        // Legacy MTMV JSON without psig/pcol/mpb defaults to empty signature and infers baseline from SUCCESS.
        JsonObject legacyObj = JsonParser.parseString(json).getAsJsonObject();
        legacyObj.remove("psig");
        legacyObj.remove("pcol");
        legacyObj.remove("mpb");
        MTMV legacy = GsonUtils.GSON.fromJson(legacyObj, MTMV.class);
        Assertions.assertEquals("", legacy.getMaterializedPolicySignature());
        Assertions.assertTrue(legacy.hasMaterializedPolicyBaseline());
        Assertions.assertTrue(legacy.isPolicySignatureMatched(""));
        Assertions.assertTrue(legacy.canBeCandidate());

        // New-format MTMV JSON with explicit mpb=false preserves unbuilt baseline even when status is SUCCESS.
        JsonObject unbuiltObj = JsonParser.parseString(json).getAsJsonObject();
        unbuiltObj.addProperty("mpb", false);
        MTMV unbuilt = GsonUtils.GSON.fromJson(unbuiltObj, MTMV.class);
        Assertions.assertFalse(unbuilt.hasMaterializedPolicyBaseline());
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
            Assertions.assertThrows(JobException.class, task::run);
            Assertions.assertEquals(7L, task.getMtmvSchemaChangeVersion());
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "auth", originalAuth);
        }
    }
}
