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

package org.apache.doris.catalog;

import org.apache.doris.alter.Alter;
import org.apache.doris.catalog.constraint.ConstraintManager;
import org.apache.doris.clone.DynamicPartitionScheduler;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.catalog.CloudFEVersionSynchronizer;
import org.apache.doris.cloud.datasource.CloudInternalCatalog;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.MTMVRelationManager;
import org.apache.doris.mtmv.MTMVService;
import org.apache.doris.nereids.trees.plans.commands.info.AlterOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnCommentOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTableCommentOp;
import org.apache.doris.nereids.trees.plans.commands.info.RenameColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.RenamePartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.RenameTableOp;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.ModifyCommentOperationLog;
import org.apache.doris.persist.ModifyTablePropertyOperationLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.TableInfo;
import org.apache.doris.persist.TableRenameColumnInfo;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TStorageMedium;

import com.google.common.collect.Maps;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class TableVersionCatalogTest {

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface DataReader<T> {
        T read(DataInputStream in) throws Exception;
    }

    private static void withCloudConfig(String cloudUniqueId, boolean runningUnitTest,
            ThrowingRunnable action) throws Exception {
        String savedCloudId = Config.cloud_unique_id;
        String savedEndpoint = Config.meta_service_endpoint;
        boolean savedCompat = Config.enable_check_compatibility_mode;
        boolean savedUnitTest = FeConstants.runningUnitTest;
        Config.cloud_unique_id = cloudUniqueId;
        if (!cloudUniqueId.isEmpty()) {
            Config.meta_service_endpoint = "127.0.0.1:20121";
            Config.enable_check_compatibility_mode = false;
        }
        FeConstants.runningUnitTest = runningUnitTest;
        try {
            action.run();
        } finally {
            Config.cloud_unique_id = savedCloudId;
            Config.meta_service_endpoint = savedEndpoint;
            Config.enable_check_compatibility_mode = savedCompat;
            FeConstants.runningUnitTest = savedUnitTest;
        }
    }

    private static <T> T roundTrip(Writable obj, DataReader<T> reader) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            obj.write(out);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return reader.read(in);
        }
    }

    private static Database createSimpleDb() {
        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1, CatalogTestUtil.testTabletId1, CatalogTestUtil.testStartVersion);
        OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
        tbl.setEnableLightSchemaChange(true);
        tbl.setIndexMeta(tbl.getBaseIndexId(), tbl.getName(), tbl.getBaseSchema(), 0,
                tbl.getSchemaHashByIndexId(tbl.getBaseIndexId()), (short) 1,
                tbl.getStorageTypeByIndexId(tbl.getBaseIndexId()), tbl.getKeysType());
        try {
            RangePartitionInfo rangeInfo = new RangePartitionInfo(
                    Collections.singletonList(tbl.getBaseSchema().get(0)));
            rangeInfo.setDataProperty(CatalogTestUtil.testPartitionId1,
                    new DataProperty(DataProperty.DEFAULT_STORAGE_MEDIUM));
            rangeInfo.setReplicaAllocation(CatalogTestUtil.testPartitionId1, new ReplicaAllocation((short) 1));
            Field piField = OlapTable.class.getDeclaredField("partitionInfo");
            piField.setAccessible(true);
            piField.set(tbl, rangeInfo);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return db;
    }

    private static Env createRealEnvSpy(EditLog editLog, InternalCatalog catalog) throws Exception {
        Env env = Mockito.spy(Env.getCurrentEnv());
        for (Object[] f : new Object[][] {
                {"editLog", editLog},
                {"constraintManager", Mockito.mock(ConstraintManager.class)}}) {
            Field field = Env.class.getDeclaredField((String) f[0]);
            field.setAccessible(true);
            field.set(env, f[1]);
        }
        DynamicPartitionScheduler dpScheduler = Mockito.mock(DynamicPartitionScheduler.class);
        Field dpField = Env.class.getDeclaredField("dynamicPartitionScheduler");
        dpField.setAccessible(true);
        dpField.set(env, dpScheduler);
        Mockito.doReturn(dpScheduler).when(env).getDynamicPartitionScheduler();
        Mockito.doReturn(editLog).when(env).getEditLog();
        Mockito.doReturn(catalog).when(env).getInternalCatalog();
        Mockito.doReturn(Mockito.mock(AnalysisManager.class)).when(env).getAnalysisManager();
        Mockito.doNothing().when(env).onTableChanged(Mockito.any(Table.class));
        Mockito.doNothing().when(env).onTableChanged(Mockito.any(Table.class), Mockito.anyString());
        return env;
    }

    private static CatalogRecycleBin createRecycleBinWithPartition(OlapTable table, Partition partition) {
        CatalogRecycleBin bin = new CatalogRecycleBin();
        Assertions.assertTrue(bin.recyclePartition(CatalogTestUtil.testDbId1, table.getId(), table.getName(),
                partition, null, null, new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 1), false, true));
        Assertions.assertNull(table.getPartition("p_recover"));
        return bin;
    }

    private static Partition createRecoverPartition() {
        return new Partition(CatalogTestUtil.testPartitionId2, "p_recover",
                new MaterializedIndex(CatalogTestUtil.testIndexId1, MaterializedIndex.IndexState.NORMAL),
                new RandomDistributionInfo(1));
    }

    private static Env mockRecycleEnv() {
        Env env = Mockito.mock(Env.class);
        MTMVService mtmv = Mockito.mock(MTMVService.class);
        Mockito.when(mtmv.getRelationManager()).thenReturn(Mockito.mock(MTMVRelationManager.class));
        Mockito.when(env.getMtmvService()).thenReturn(mtmv);
        Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));
        return env;
    }

    // ==================== 1. TableAttributes Guard & OlapTable Advance ====================

    @Test
    public void testTableAttributesGuardAndOlapTableAdvance() throws Exception {
        TableAttributes attrs = new TableAttributes();
        long initVer = TableAttributes.TABLE_INIT_VERSION;
        Assertions.assertEquals(initVer, attrs.getVisibleVersion());
        Assertions.assertFalse(attrs.updateVisibleVersionAndTime(0L, 1000L));
        Assertions.assertFalse(attrs.updateVisibleVersionAndTime(initVer, 1000L));
        Assertions.assertEquals(initVer, attrs.getVisibleVersion());

        Assertions.assertTrue(attrs.updateVisibleVersionAndTime(5L, 5000L));
        Assertions.assertEquals(5L, attrs.getVisibleVersion());
        Assertions.assertEquals(5000L, attrs.getVisibleVersionTime());
        Assertions.assertFalse(attrs.updateVisibleVersionAndTime(3L, 9000L));
        Assertions.assertFalse(attrs.updateVisibleVersionAndTime(5L, 5000L));
        Assertions.assertFalse(attrs.updateVisibleVersionAndTime(5L, 4000L));
        Assertions.assertTrue(attrs.updateVisibleVersionAndTime(5L, 5500L));
        Assertions.assertEquals(5500L, attrs.getVisibleVersionTime());
        Assertions.assertTrue(attrs.updateVisibleVersionAndTime(6L, 6000L));
        Assertions.assertEquals(6L, attrs.getVisibleVersion());

        OlapTable table = new OlapTable();
        long v0 = table.getVisibleVersion();
        Pair<Long, Long> p1 = table.advanceVisibleVersion();
        Assertions.assertEquals(v0 + 1, p1.first.longValue());
        Assertions.assertEquals(p1.second.longValue(), table.getVisibleVersionTime());
        Pair<Long, Long> p2 = table.advanceVisibleVersion();
        Assertions.assertEquals(v0 + 2, p2.first.longValue());
        Assertions.assertEquals(v0 + 2, table.getVisibleVersion());
    }

    // ==================== 2. CloudInternalCatalog.updateCloudTableVersion ====================

    @Test
    public void testCloudUpdateTableVersionSingleBatchRetryFallbackAndErrors() throws Exception {
        withCloudConfig("test_cloud_unique_id", false, () -> {
            CloudEnv cloudEnv = Mockito.mock(CloudEnv.class);
            CloudFEVersionSynchronizer sync = Mockito.mock(CloudFEVersionSynchronizer.class);
            Mockito.when(cloudEnv.getCloudFEVersionSynchronizer()).thenReturn(sync);
            MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                    MockedStatic<MetaServiceProxy> proxyStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(cloudEnv);
                proxyStatic.when(MetaServiceProxy::getInstance).thenReturn(proxy);

                CloudInternalCatalog catalog = new CloudInternalCatalog();
                OlapTable t1 = Mockito.mock(OlapTable.class);
                OlapTable t2 = Mockito.mock(OlapTable.class);
                Mockito.when(t1.getId()).thenReturn(1001L);
                Mockito.when(t2.getId()).thenReturn(1002L);

                // Single + batch success
                Cloud.UpdateTableVersionResponse singleResp = Cloud.UpdateTableVersionResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK))
                        .addTableVersions(10L).build();
                Cloud.UpdateTableVersionResponse batchResp = Cloud.UpdateTableVersionResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK))
                        .addTableVersions(11L).addTableVersions(22L).build();
                Mockito.when(proxy.updateTableVersion(Mockito.any())).thenReturn(singleResp, batchResp);

                Assertions.assertTrue(catalog.updateCloudTableVersion(100L, t1));
                Mockito.verify(t1).setCachedTableVersion(10L);
                Mockito.verify(sync).pushVersionAsync(100L, t1, 10L);

                Assertions.assertTrue(catalog.updateCloudTableVersion(100L, t1, t2));
                ArgumentCaptor<Cloud.UpdateTableVersionRequest> reqCap =
                        ArgumentCaptor.forClass(Cloud.UpdateTableVersionRequest.class);
                Mockito.verify(proxy, Mockito.times(2)).updateTableVersion(reqCap.capture());
                Assertions.assertEquals(Arrays.asList(1001L, 1002L), reqCap.getValue().getTableIdsList());
                Mockito.verify(t1).setCachedTableVersion(11L);
                Mockito.verify(t2).setCachedTableVersion(22L);
                Mockito.verify(sync).pushVersionAsync(100L, t2, 22L);

                // UNIMPLEMENTED fallback (no retry, no cache update)
                Mockito.reset(proxy, t1);
                Mockito.when(t1.getId()).thenReturn(2001L);
                Mockito.when(proxy.updateTableVersion(Mockito.any())).thenThrow(
                        new RpcException("127.0.0.1", "UNIMPLEMENTED",
                                new StatusRuntimeException(Status.UNIMPLEMENTED)));
                Assertions.assertFalse(catalog.updateCloudTableVersion(200L, t1));
                Mockito.verify(proxy, Mockito.times(1)).updateTableVersion(Mockito.any());
                Mockito.verify(t1, Mockito.never()).setCachedTableVersion(Mockito.anyLong());

                // KV_TXN_CONFLICT retry then success
                Mockito.reset(proxy, t1, sync);
                Mockito.when(t1.getId()).thenReturn(3001L);
                Cloud.UpdateTableVersionResponse conflict = Cloud.UpdateTableVersionResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.KV_TXN_CONFLICT)).build();
                Cloud.UpdateTableVersionResponse ok = Cloud.UpdateTableVersionResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK))
                        .addTableVersions(7L).build();
                Mockito.when(proxy.updateTableVersion(Mockito.any())).thenReturn(conflict, ok);
                Assertions.assertTrue(catalog.updateCloudTableVersion(300L, t1));
                Mockito.verify(proxy, Mockito.times(2)).updateTableVersion(Mockito.any());
                Mockito.verify(t1).setCachedTableVersion(7L);
                Mockito.verify(sync).pushVersionAsync(300L, t1, 7L);

                // Non-retryable MS error (1 attempt) + persistent RpcException (all retries)
                Mockito.reset(proxy);
                Cloud.UpdateTableVersionResponse err = Cloud.UpdateTableVersionResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.INVALID_ARGUMENT).setMsg("bad args")).build();
                Mockito.when(proxy.updateTableVersion(Mockito.any())).thenReturn(err);
                Assertions.assertThrows(DdlException.class, () -> catalog.updateCloudTableVersion(400L, t1));
                Mockito.verify(proxy, Mockito.times(1)).updateTableVersion(Mockito.any());

                Mockito.reset(proxy);
                Mockito.when(proxy.updateTableVersion(Mockito.any())).thenThrow(
                        new RpcException("127.0.0.1", "unavailable", new StatusRuntimeException(Status.UNAVAILABLE)));
                Assertions.assertThrows(DdlException.class, () -> catalog.updateCloudTableVersion(400L, t1));
                Mockito.verify(proxy, Mockito.times(Config.metaServiceRpcRetryTimes()))
                        .updateTableVersion(Mockito.any());
            }
        });
    }

    // ==================== 3. RECOVER PARTITION ====================

    @Test
    public void testRecoverPartitionNonCloudAndCloud() throws Exception {
        // Non-Cloud advances visibleVersion
        withCloudConfig("", FeConstants.runningUnitTest, () -> {
            Database db = createSimpleDb();
            OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            long beforeVer = tbl.getVisibleVersion();
            CatalogRecycleBin bin = createRecycleBinWithPartition(tbl, createRecoverPartition());
            Env env = mockRecycleEnv();
            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                bin.recoverPartition(CatalogTestUtil.testDbId1, tbl, "p_recover", -1L, "");
                Assertions.assertNotNull(tbl.getPartition("p_recover"));
                Assertions.assertEquals(beforeVer + 1, tbl.getVisibleVersion());
            }
        });

        // Cloud: RPC true (no invalidate), RPC false (fallback invalidate), RPC throws (no state mutation)
        withCloudConfig("test_cloud_unique_id", FeConstants.runningUnitTest, () -> {
            for (int mode = 0; mode < 3; mode++) {
                Database db = createSimpleDb();
                OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
                Partition part = createRecoverPartition();
                CatalogRecycleBin bin = createRecycleBinWithPartition(tbl, part);
                Env env = mockRecycleEnv();
                Mockito.when(env.invalidCacheForCloud()).thenReturn(true);
                CloudInternalCatalog cloudCatalog = Mockito.mock(CloudInternalCatalog.class);
                if (mode == 0) {
                    Mockito.when(cloudCatalog.updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl)).thenReturn(true);
                } else if (mode == 1) {
                    Mockito.when(cloudCatalog.updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl))
                            .thenReturn(false);
                } else {
                    Mockito.when(cloudCatalog.updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl))
                            .thenThrow(new DdlException("ms error"));
                }
                try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                    envStatic.when(Env::getCurrentEnv).thenReturn(env);
                    envStatic.when(Env::getCurrentInternalCatalog).thenReturn(cloudCatalog);
                    if (mode == 2) {
                        Assertions.assertThrows(DdlException.class,
                                () -> bin.recoverPartition(CatalogTestUtil.testDbId1, tbl, "p_recover", -1L, ""));
                        Assertions.assertNull(tbl.getPartition("p_recover"));
                        Assertions.assertTrue(
                                bin.isRecyclePartition(CatalogTestUtil.testDbId1, tbl.getId(), part.getId()));
                    } else {
                        bin.recoverPartition(CatalogTestUtil.testDbId1, tbl, "p_recover", -1L, "");
                        Assertions.assertNotNull(tbl.getPartition("p_recover"));
                        Mockito.verify(cloudCatalog).updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl);
                        Mockito.verify(env, Mockito.times(mode == 0 ? 0 : 1)).invalidCacheForCloud();
                    }
                }
            }
        });
    }

    // ==================== 4. RENAME & MODIFY COMMENT ====================

    @Test
    public void testRenameAndModifyCommentNonCloudAndCloud() throws Exception {
        Method tblCommentMethod = Alter.class.getDeclaredMethod(
                "processModifyTableComment", Database.class, OlapTable.class, AlterOp.class);
        tblCommentMethod.setAccessible(true);
        Method colCommentMethod = Alter.class.getDeclaredMethod(
                "processModifyColumnComment", Database.class, OlapTable.class, List.class);
        colCommentMethod.setAccessible(true);

        // Non-Cloud: advance + Gson round-trip + replay + legacy 0L guard
        withCloudConfig("", FeConstants.runningUnitTest, () -> {
            Database masterDb = createSimpleDb();
            OlapTable masterTbl = (OlapTable) masterDb.getTableNullable(CatalogTestUtil.testTableId1);
            long ver = masterTbl.getVisibleVersion();
            Database followerDb = createSimpleDb();
            OlapTable followerTbl = (OlapTable) followerDb.getTableNullable(CatalogTestUtil.testTableId1);

            EditLog editLog = Mockito.mock(EditLog.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Mockito.when(catalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(followerDb);
            Env env = createRealEnvSpy(editLog, catalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);

                env.renameTable(masterDb, masterTbl, new RenameTableOp("testTableRenamed"));
                Assertions.assertEquals(ver + 1, masterTbl.getVisibleVersion());
                ArgumentCaptor<TableInfo> tblCap = ArgumentCaptor.forClass(TableInfo.class);
                Mockito.verify(editLog).logTableRename(tblCap.capture());
                env.replayRenameTable(roundTrip(tblCap.getValue(), TableInfo::read));
                Assertions.assertEquals(ver + 1, followerTbl.getVisibleVersion());

                env.renamePartition(masterDb, masterTbl,
                        new RenamePartitionOp(CatalogTestUtil.testPartition1, "p_renamed"));
                Assertions.assertEquals(ver + 2, masterTbl.getVisibleVersion());
                ArgumentCaptor<TableInfo> partCap = ArgumentCaptor.forClass(TableInfo.class);
                Mockito.verify(editLog).logPartitionRename(partCap.capture());
                env.replayRenamePartition(roundTrip(partCap.getValue(), TableInfo::read));
                Assertions.assertEquals(ver + 2, followerTbl.getVisibleVersion());

                String col1 = masterTbl.getBaseSchema().get(1).getName();
                env.renameColumn(masterDb, masterTbl, new RenameColumnOp(col1, col1 + "_new"));
                Assertions.assertEquals(ver + 3, masterTbl.getVisibleVersion());
                ArgumentCaptor<TableRenameColumnInfo> colCap = ArgumentCaptor.forClass(TableRenameColumnInfo.class);
                Mockito.verify(editLog).logColumnRename(colCap.capture());
                env.replayRenameColumn(roundTrip(colCap.getValue(), TableRenameColumnInfo::read));
                Assertions.assertEquals(ver + 3, followerTbl.getVisibleVersion());

                Alter alter = new Alter();
                tblCommentMethod.invoke(alter, masterDb, masterTbl, new ModifyTableCommentOp("tbl comment"));
                colCommentMethod.invoke(alter, masterDb, masterTbl,
                        Collections.singletonList(new ModifyColumnCommentOp(
                                masterTbl.getBaseSchema().get(0).getName(), "col comment")));
                Assertions.assertEquals(ver + 5, masterTbl.getVisibleVersion());
                ArgumentCaptor<ModifyCommentOperationLog> cmtCap =
                        ArgumentCaptor.forClass(ModifyCommentOperationLog.class);
                Mockito.verify(editLog, Mockito.times(2)).logModifyComment(cmtCap.capture());
                alter.replayModifyComment(roundTrip(cmtCap.getAllValues().get(0), ModifyCommentOperationLog::read));
                Assertions.assertEquals(ver + 4, followerTbl.getVisibleVersion());
                alter.replayModifyComment(roundTrip(cmtCap.getAllValues().get(1), ModifyCommentOperationLog::read));
                Assertions.assertEquals(ver + 5, followerTbl.getVisibleVersion());

                // Legacy 0L replay guard
                followerTbl.updateVisibleVersionAndTime(10L, 10000L);
                env.replayRenamePartition(roundTrip(TableInfo.createForPartitionRename(
                        CatalogTestUtil.testDbId1, followerTbl.getId(), CatalogTestUtil.testPartitionId1,
                        "p_renamed", "p_renamed2"), TableInfo::read));
                alter.replayModifyComment(roundTrip(ModifyCommentOperationLog.forTable(
                        CatalogTestUtil.testDbId1, followerTbl.getId(), "legacy"), ModifyCommentOperationLog::read));
                Assertions.assertEquals(10L, followerTbl.getVisibleVersion());
            }
        });

        // Cloud: all 5 call updateCloudTableVersion and write 0L EditLog
        withCloudConfig("test_cloud_unique_id", FeConstants.runningUnitTest, () -> {
            Database db = createSimpleDb();
            OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            EditLog editLog = Mockito.mock(EditLog.class);
            CloudInternalCatalog cloudCatalog = Mockito.mock(CloudInternalCatalog.class);
            Mockito.when(cloudCatalog.updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl)).thenReturn(true);
            Env env = createRealEnvSpy(editLog, cloudCatalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(cloudCatalog);

                env.renameTable(db, tbl, new RenameTableOp("cloudTblRenamed"));
                env.renamePartition(db, tbl, new RenamePartitionOp(CatalogTestUtil.testPartition1, "cloud_p"));
                String col1 = tbl.getBaseSchema().get(1).getName();
                env.renameColumn(db, tbl, new RenameColumnOp(col1, col1 + "_c"));
                Alter alter = new Alter();
                tblCommentMethod.invoke(alter, db, tbl, new ModifyTableCommentOp("cloud comment"));
                colCommentMethod.invoke(alter, db, tbl,
                        Collections.singletonList(new ModifyColumnCommentOp(col1 + "_c", "cloud col comment")));

                Mockito.verify(cloudCatalog, Mockito.times(5)).updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl);
                ArgumentCaptor<TableInfo> tblCap = ArgumentCaptor.forClass(TableInfo.class);
                Mockito.verify(editLog).logTableRename(tblCap.capture());
                Assertions.assertEquals(0L, tblCap.getValue().getTableVersion());
                ArgumentCaptor<TableInfo> partCap = ArgumentCaptor.forClass(TableInfo.class);
                Mockito.verify(editLog).logPartitionRename(partCap.capture());
                Assertions.assertEquals(0L, partCap.getValue().getTableVersion());
                ArgumentCaptor<TableRenameColumnInfo> colCap = ArgumentCaptor.forClass(TableRenameColumnInfo.class);
                Mockito.verify(editLog).logColumnRename(colCap.capture());
                Assertions.assertEquals(0L, colCap.getValue().getTableVersion());
                ArgumentCaptor<ModifyCommentOperationLog> cmtCap =
                        ArgumentCaptor.forClass(ModifyCommentOperationLog.class);
                Mockito.verify(editLog, Mockito.times(2)).logModifyComment(cmtCap.capture());
                cmtCap.getAllValues().forEach(l -> Assertions.assertEquals(0L, l.getTableVersion()));
            }
        });
    }

    // ==================== 5. ALTER TABLE SET PROPERTIES & RPC FAILURE ATOMICITY ====================

    @Test
    public void testModifyTablePropertiesNonCloudCloudAndFailureAtomicity() throws Exception {
        // Non-Cloud: all 5 property entrypoints + replay + legacy 0L guard
        withCloudConfig("", FeConstants.runningUnitTest, () -> {
            Database masterDb = createSimpleDb();
            OlapTable masterTbl = (OlapTable) masterDb.getTableNullable(CatalogTestUtil.testTableId1);
            long ver = masterTbl.getVisibleVersion();
            Database followerDb = createSimpleDb();
            OlapTable followerTbl = (OlapTable) followerDb.getTableNullable(CatalogTestUtil.testTableId1);

            EditLog editLog = Mockito.mock(EditLog.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Mockito.when(catalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(followerDb);
            Env env = createRealEnvSpy(editLog, catalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                envStatic.when(Env::getCurrentSystemInfo).thenReturn(Mockito.mock(SystemInfoService.class));

                applyAllFiveTableProperties(env, masterDb, masterTbl);
                Assertions.assertEquals(ver + 5, masterTbl.getVisibleVersion());

                ArgumentCaptor<ModifyTablePropertyOperationLog> genCap =
                        ArgumentCaptor.forClass(ModifyTablePropertyOperationLog.class);
                Mockito.verify(editLog).logModifyTableProperties(genCap.capture());
                env.replayModifyTableProperty(OperationType.OP_MODIFY_TABLE_PROPERTIES,
                        roundTrip(genCap.getValue(), ModifyTablePropertyOperationLog::read));
                Assertions.assertEquals(ver + 1, followerTbl.getVisibleVersion());

                ArgumentCaptor<ModifyTablePropertyOperationLog> repCap =
                        ArgumentCaptor.forClass(ModifyTablePropertyOperationLog.class);
                Mockito.verify(editLog).logModifyReplicationNum(repCap.capture());
                env.replayModifyTableProperty(OperationType.OP_MODIFY_REPLICATION_NUM,
                        roundTrip(repCap.getValue(), ModifyTablePropertyOperationLog::read));
                Assertions.assertEquals(ver + 2, followerTbl.getVisibleVersion());

                ArgumentCaptor<ModifyTablePropertyOperationLog> binlogCap =
                        ArgumentCaptor.forClass(ModifyTablePropertyOperationLog.class);
                Mockito.verify(editLog, Mockito.times(2)).logUpdateBinlogConfig(binlogCap.capture());
                env.replayModifyTableProperty(OperationType.OP_UPDATE_BINLOG_CONFIG,
                        roundTrip(binlogCap.getAllValues().get(0), ModifyTablePropertyOperationLog::read));
                env.replayModifyTableProperty(OperationType.OP_UPDATE_BINLOG_CONFIG,
                        roundTrip(binlogCap.getAllValues().get(1), ModifyTablePropertyOperationLog::read));
                Assertions.assertEquals(ver + 4, followerTbl.getVisibleVersion());

                ArgumentCaptor<ModifyTablePropertyOperationLog> dynCap =
                        ArgumentCaptor.forClass(ModifyTablePropertyOperationLog.class);
                Mockito.verify(editLog).logDynamicPartition(dynCap.capture());
                env.replayModifyTableProperty(OperationType.OP_DYNAMIC_PARTITION,
                        roundTrip(dynCap.getValue(), ModifyTablePropertyOperationLog::read));
                Assertions.assertEquals(ver + 5, followerTbl.getVisibleVersion());

                followerTbl.updateVisibleVersionAndTime(12L, 12000L);
                ModifyTablePropertyOperationLog legacy = new ModifyTablePropertyOperationLog(
                        CatalogTestUtil.testDbId1, followerTbl.getId(), followerTbl.getName(),
                        Collections.singletonMap(PropertyAnalyzer.PROPERTIES_DISABLE_AUTO_COMPACTION, "false"));
                env.replayModifyTableProperty(OperationType.OP_MODIFY_TABLE_PROPERTIES,
                        roundTrip(legacy, ModifyTablePropertyOperationLog::read));
                Assertions.assertEquals(12L, followerTbl.getVisibleVersion());
            }
        });

        // Cloud: all 5 call RPC and write 0L EditLog
        withCloudConfig("test_cloud_unique_id", FeConstants.runningUnitTest, () -> {
            Database db = createSimpleDb();
            OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            EditLog editLog = Mockito.mock(EditLog.class);
            CloudInternalCatalog cloudCatalog = Mockito.mock(CloudInternalCatalog.class);
            Mockito.when(cloudCatalog.updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl)).thenReturn(true);
            Env env = createRealEnvSpy(editLog, cloudCatalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(cloudCatalog);
                envStatic.when(Env::getCurrentSystemInfo).thenReturn(Mockito.mock(SystemInfoService.class));

                applyAllFiveTableProperties(env, db, tbl);
                Mockito.verify(cloudCatalog, Mockito.times(5)).updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl);

                ArgumentCaptor<ModifyTablePropertyOperationLog> cap =
                        ArgumentCaptor.forClass(ModifyTablePropertyOperationLog.class);
                Mockito.verify(editLog).logModifyTableProperties(cap.capture());
                Assertions.assertEquals(0L, cap.getValue().getTableVersion());
                Mockito.verify(editLog).logModifyReplicationNum(cap.capture());
                Assertions.assertEquals(0L, cap.getValue().getTableVersion());
                Mockito.verify(editLog).logDynamicPartition(cap.capture());
                Assertions.assertEquals(0L, cap.getValue().getTableVersion());
                ArgumentCaptor<ModifyTablePropertyOperationLog> binlogCap =
                        ArgumentCaptor.forClass(ModifyTablePropertyOperationLog.class);
                Mockito.verify(editLog, Mockito.times(2)).logUpdateBinlogConfig(binlogCap.capture());
                binlogCap.getAllValues().forEach(l -> Assertions.assertEquals(0L, l.getTableVersion()));
            }
        });

        // Cloud RPC failure atomicity: renameColumn & modifyTableDynamicPartition do not mutate state or EditLog
        withCloudConfig("test_cloud_unique_id", FeConstants.runningUnitTest, () -> {
            Database db = createSimpleDb();
            OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            String origColName = tbl.getBaseSchema().get(1).getName();
            TableProperty origProp = tbl.getTableProperty();
            EditLog editLog = Mockito.mock(EditLog.class);
            CloudInternalCatalog cloudCatalog = Mockito.mock(CloudInternalCatalog.class);
            Mockito.when(cloudCatalog.updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl))
                    .thenThrow(new DdlException("mock cloud rpc failure"));
            Env env = createRealEnvSpy(editLog, cloudCatalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(cloudCatalog);
                envStatic.when(Env::getCurrentSystemInfo).thenReturn(Mockito.mock(SystemInfoService.class));

                Assertions.assertThrows(DdlException.class,
                        () -> env.renameColumn(db, tbl, new RenameColumnOp(origColName, origColName + "_failed")));
                Assertions.assertEquals(origColName, tbl.getBaseSchema().get(1).getName());
                Mockito.verify(editLog, Mockito.never()).logColumnRename(Mockito.any());

                Map<String, String> dynProps = Maps.newHashMap();
                dynProps.put(DynamicPartitionProperty.ENABLE, "false");
                dynProps.put(DynamicPartitionProperty.REPLICATION_ALLOCATION, "tag.location.default: 1");
                tbl.writeLock();
                try {
                    Assertions.assertThrows(DdlException.class,
                            () -> env.modifyTableDynamicPartition(db, tbl, dynProps));
                } finally {
                    tbl.writeUnlock();
                }
                Assertions.assertSame(origProp, tbl.getTableProperty());
                Mockito.verify(editLog, Mockito.never()).logDynamicPartition(Mockito.any());
            }
        });
    }

    private static void applyAllFiveTableProperties(Env env, Database db, OlapTable tbl) throws Exception {
        tbl.writeLock();
        try {
            Map<String, String> genProps = Maps.newHashMap();
            genProps.put(PropertyAnalyzer.PROPERTIES_DISABLE_AUTO_COMPACTION, "true");
            env.modifyTableProperties(db, tbl, genProps);

            Map<String, String> repProps = Maps.newHashMap();
            repProps.put(PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION, "tag.location.default: 1");
            env.modifyTableDefaultReplicaAllocation(db, tbl, repProps);

            BinlogConfig binlogConfig = new BinlogConfig();
            binlogConfig.setEnable(true);
            env.updateBinlogConfig(db, tbl, binlogConfig);

            ChangelogConfig changelogConfig = new ChangelogConfig(true, 86400L, false);
            changelogConfig.setConfigVersion(1L);
            env.updateChangelogConfig(db, tbl, changelogConfig);

            Map<String, String> dynProps = Maps.newHashMap();
            dynProps.put(DynamicPartitionProperty.ENABLE, "false");
            dynProps.put(DynamicPartitionProperty.REPLICATION_ALLOCATION, "tag.location.default: 1");
            env.modifyTableDynamicPartition(db, tbl, dynProps);
        } finally {
            tbl.writeUnlock();
        }
    }
}
