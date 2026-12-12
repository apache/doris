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

package org.apache.doris.alter;

import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.CloudTabletStatMgr;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.constraint.ConstraintManager;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.catalog.CloudFEVersionSynchronizer;
import org.apache.doris.cloud.datasource.CloudInternalCatalog;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.io.Writable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.load.GroupCommitManager;
import org.apache.doris.mtmv.MTMVRelationManager;
import org.apache.doris.mtmv.MTMVService;
import org.apache.doris.nereids.trees.plans.commands.DropMaterializedViewCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AlterOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropRollupOp;
import org.apache.doris.persist.BatchDropInfo;
import org.apache.doris.persist.DropInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.ReplaceTableOperationLog;
import org.apache.doris.persist.TableAddOrDropColumnsInfo;
import org.apache.doris.persist.TableAddOrDropInvertedIndicesInfo;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.query.QueryStats;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.transaction.GlobalTransactionMgrIface;

import com.google.common.collect.Lists;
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
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

public class TableVersionAlterTest {

    private static final long SHADOW_INDEX_ID = 9001L;
    private static final long ROLLUP_INDEX_ID = 9002L;
    private static final long SECOND_TABLE_ID = 200L;
    private static final long ROLLUP_ID_1 = 9101L;
    private static final long ROLLUP_ID_2 = 9102L;

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface DataReader<T> {
        T read(DataInputStream in) throws Exception;
    }

    private static void withMode(String cloudUniqueId, boolean runningUnitTest,
            ThrowingRunnable action) throws Exception {
        String savedCloudId = Config.cloud_unique_id;
        boolean savedUnitTest = FeConstants.runningUnitTest;
        Config.cloud_unique_id = cloudUniqueId;
        FeConstants.runningUnitTest = runningUnitTest;
        try {
            action.run();
        } finally {
            Config.cloud_unique_id = savedCloudId;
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
        return CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1, CatalogTestUtil.testTabletId1, CatalogTestUtil.testStartVersion);
    }

    private static Database createTwoTableDb() throws Exception {
        Database db1 = createSimpleDb();
        Database db2 = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1, SECOND_TABLE_ID, CatalogTestUtil.testPartitionId2,
                CatalogTestUtil.testIndexId2, CatalogTestUtil.testTabletId2, CatalogTestUtil.testStartVersion);
        for (OlapTable t : new OlapTable[] {
                (OlapTable) db1.getTableNullable(CatalogTestUtil.testTableId1),
                (OlapTable) db2.getTableNullable(SECOND_TABLE_ID)}) {
            t.setIndexMeta(t.getBaseIndexId(), t.getName(), t.getBaseSchema(), 0,
                    t.getSchemaHashByIndexId(t.getBaseIndexId()), (short) 1,
                    t.getStorageTypeByIndexId(t.getBaseIndexId()), t.getKeysType());
        }
        OlapTable t2 = (OlapTable) db2.getTableNullable(SECOND_TABLE_ID);
        t2.checkAndSetName("testTableReplace", false);
        db1.registerTable(t2);
        return db1;
    }

    private static Database createTableWithRollups() {
        Database db = createSimpleDb();
        OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
        tbl.setIndexMeta(tbl.getBaseIndexId(), tbl.getName(), tbl.getBaseSchema(), 0,
                tbl.getSchemaHashByIndexId(tbl.getBaseIndexId()), (short) 1,
                tbl.getStorageTypeByIndexId(tbl.getBaseIndexId()), tbl.getKeysType());
        Partition partition = tbl.getPartition(CatalogTestUtil.testPartitionId1);
        List<Column> rollupSchema = Lists.newArrayList(tbl.getBaseSchema().get(0));
        for (long idxId : new long[] {ROLLUP_ID_1, ROLLUP_ID_2}) {
            partition.createRollupIndex(new MaterializedIndex(idxId, MaterializedIndex.IndexState.NORMAL));
            tbl.setIndexMeta(idxId, "r_" + idxId, rollupSchema, 0, 123, (short) 1,
                    tbl.getStorageTypeByIndexId(CatalogTestUtil.testIndexId1), KeysType.DUP_KEYS);
        }
        return db;
    }

    private static Env mockEnv(EditLog editLog, InternalCatalog catalog) {
        Env env = Mockito.mock(Env.class);
        MTMVService mtmv = Mockito.mock(MTMVService.class);
        Mockito.when(mtmv.getRelationManager()).thenReturn(Mockito.mock(MTMVRelationManager.class));
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getCurrentCatalog()).thenReturn(catalog);
        Mockito.when(env.getMtmvService()).thenReturn(mtmv);
        Mockito.when(env.getConstraintManager()).thenReturn(Mockito.mock(ConstraintManager.class));
        Mockito.when(env.getGroupCommitManager()).thenReturn(Mockito.mock(GroupCommitManager.class));
        Mockito.when(env.getAnalysisManager()).thenReturn(Mockito.mock(AnalysisManager.class));
        Mockito.when(env.getQueryStats()).thenReturn(Mockito.mock(QueryStats.class));
        return env;
    }

    private static void stubCatalogDb(InternalCatalog catalog, Database db) throws Exception {
        Mockito.when(catalog.getName()).thenReturn("internal");
        Mockito.when(catalog.getDbNullable(CatalogTestUtil.testDbId1)).thenReturn(db);
        Mockito.when(catalog.getDbNullable(Mockito.anyString())).thenReturn(db);
        Mockito.when(catalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(db);
        Mockito.when(catalog.getDbOrDdlException(Mockito.anyString())).thenReturn(db);
        Mockito.when(catalog.getDbOrException(Mockito.eq(CatalogTestUtil.testDbId1), Mockito.any())).thenReturn(db);
    }

    private static SchemaChangeJobV2 prepareSchemaChangeJob(OlapTable tbl, boolean cloud) {
        SchemaChangeJobV2 job = cloud
                ? new CloudSchemaChangeJobV2("", 101L, CatalogTestUtil.testDbId1, tbl.getId(), tbl.getName(), 60000L)
                : new SchemaChangeJobV2("", 101L, CatalogTestUtil.testDbId1, tbl.getId(), tbl.getName(), 60000L);
        List<Column> newSchema = Lists.newArrayList(tbl.getBaseSchema());
        newSchema.add(new Column("v_extra", Type.BIGINT, false, null, true, null, ""));
        MaterializedIndex shadowIdx = new MaterializedIndex(SHADOW_INDEX_ID, MaterializedIndex.IndexState.SHADOW);
        job.addIndexSchema(SHADOW_INDEX_ID, CatalogTestUtil.testIndexId1,
                SchemaChangeHandler.SHADOW_NAME_PREFIX + tbl.getName(), 2, 12345, (short) 1, newSchema);
        job.partitionIndexMap.put(CatalogTestUtil.testPartitionId1, SHADOW_INDEX_ID, shadowIdx);
        tbl.getPartition(CatalogTestUtil.testPartitionId1).createRollupIndex(shadowIdx);
        tbl.setIndexMeta(SHADOW_INDEX_ID, SchemaChangeHandler.SHADOW_NAME_PREFIX + tbl.getName(), newSchema, 2, 12345,
                (short) 1, tbl.getStorageTypeByIndexId(CatalogTestUtil.testIndexId1), KeysType.DUP_KEYS);
        tbl.setState(OlapTableState.SCHEMA_CHANGE);
        job.schemaChangeBatchTask = new AgentBatchTask();
        job.setJobState(AlterJobV2.JobState.RUNNING);
        return job;
    }

    private static RollupJobV2 prepareRollupJob(OlapTable tbl, boolean cloud) throws Exception {
        List<Column> schema = Lists.newArrayList(new Column("k1", Type.INT, true, null, true, null, ""));
        RollupJobV2 job = cloud
                ? new CloudRollupJobV2("", 201L, CatalogTestUtil.testDbId1, tbl.getId(), tbl.getName(), 60000L,
                        CatalogTestUtil.testIndexId1, ROLLUP_INDEX_ID, tbl.getName(), "r1",
                        schema, null, 111, 222, KeysType.DUP_KEYS, (short) 1,
                        new OriginStatement("", 0), Collections.emptyMap())
                : new RollupJobV2("", 201L, CatalogTestUtil.testDbId1, tbl.getId(), tbl.getName(), 60000L,
                        CatalogTestUtil.testIndexId1, ROLLUP_INDEX_ID, tbl.getName(), "r1",
                        schema, null, 111, 222, KeysType.DUP_KEYS, (short) 1,
                        new OriginStatement("", 0), Collections.emptyMap());
        MaterializedIndex idx = new MaterializedIndex(ROLLUP_INDEX_ID, MaterializedIndex.IndexState.SHADOW);
        job.partitionIdToRollupIndex.put(CatalogTestUtil.testPartitionId1, idx);
        tbl.getPartition(CatalogTestUtil.testPartitionId1).createRollupIndex(idx);
        tbl.setIndexMeta(ROLLUP_INDEX_ID, "r1", schema, 0, 222, (short) 1,
                tbl.getStorageTypeByIndexId(CatalogTestUtil.testIndexId1), KeysType.DUP_KEYS);
        tbl.setState(OlapTableState.ROLLUP);
        Field f = RollupJobV2.class.getDeclaredField("rollupBatchTask");
        f.setAccessible(true);
        f.set(job, new AgentBatchTask());
        job.setJobState(AlterJobV2.JobState.RUNNING);
        return job;
    }

    private static IndexChangeJob createRunningIndexJob(long jobId, OlapTable tbl, boolean isDropOp) throws Exception {
        IndexChangeJob job = new IndexChangeJob(jobId, CatalogTestUtil.testDbId1, tbl.getId(), tbl.getName(),
                60000L, 1, tbl.getBaseSchema(), Collections.emptyList());
        job.setOriginIndexId(CatalogTestUtil.testIndexId1);
        job.setAlterInvertedIndexInfo(isDropOp, Collections.emptyList());
        job.setPartitionId(CatalogTestUtil.testPartitionId1);
        job.setPartitionName(CatalogTestUtil.testPartition1);
        job.setJobState(IndexChangeJob.JobState.RUNNING);
        Field f = IndexChangeJob.class.getDeclaredField("invertedIndexBatchTask");
        f.setAccessible(true);
        f.set(job, new AgentBatchTask());
        return job;
    }

    // ==================== 1. Async SchemaChange & Rollup ====================

    @Test
    public void testAsyncSchemaChangeAndRollupNonCloudAndCloud() throws Exception {
        // Non-Cloud SchemaChange: finish + replay + legacy 0L + cancel
        withMode("", true, () -> {
            Database masterDb = createSimpleDb();
            OlapTable masterTbl = (OlapTable) masterDb.getTableNullable(CatalogTestUtil.testTableId1);
            long before = masterTbl.getVisibleVersion();
            SchemaChangeJobV2 masterJob = prepareSchemaChangeJob(masterTbl, false);

            EditLog editLog = Mockito.mock(EditLog.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            stubCatalogDb(catalog, masterDb);
            Env env = mockEnv(editLog, catalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                envStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));

                masterJob.runRunningJob();
                Assertions.assertEquals(before + 1, masterTbl.getVisibleVersion());
                ArgumentCaptor<AlterJobV2> cap = ArgumentCaptor.forClass(AlterJobV2.class);
                Mockito.verify(editLog).logAlterJob(cap.capture());
                AlterJobV2 replayed = roundTrip(cap.getValue(), AlterJobV2::read);

                Database followerDb = createSimpleDb();
                OlapTable followerTbl = (OlapTable) followerDb.getTableNullable(CatalogTestUtil.testTableId1);
                SchemaChangeJobV2 followerJob = prepareSchemaChangeJob(followerTbl, false);
                stubCatalogDb(catalog, followerDb);
                followerJob.replay(replayed);
                Assertions.assertEquals(before + 1, followerTbl.getVisibleVersion());

                // Legacy 0L replay guard
                Database legacyDb = createSimpleDb();
                OlapTable legacyTbl = (OlapTable) legacyDb.getTableNullable(CatalogTestUtil.testTableId1);
                legacyTbl.updateVisibleVersionAndTime(5L, 5000L);
                SchemaChangeJobV2 legacyJob = prepareSchemaChangeJob(legacyTbl, false);
                SchemaChangeJobV2 legacyLog = new SchemaChangeJobV2("", 101L, CatalogTestUtil.testDbId1,
                        legacyTbl.getId(), legacyTbl.getName(), 60000L);
                legacyLog.setJobState(AlterJobV2.JobState.FINISHED);
                stubCatalogDb(catalog, legacyDb);
                legacyJob.replay(legacyLog);
                Assertions.assertEquals(5L, legacyTbl.getVisibleVersion());

                // Cancelled SchemaChange does not advance
                Database cancelDb = createSimpleDb();
                OlapTable cancelTbl = (OlapTable) cancelDb.getTableNullable(CatalogTestUtil.testTableId1);
                long cancelBefore = cancelTbl.getVisibleVersion();
                SchemaChangeJobV2 cancelJob = prepareSchemaChangeJob(cancelTbl, false);
                stubCatalogDb(catalog, cancelDb);
                Assertions.assertTrue(cancelJob.cancelImpl("user cancelled"));
                Assertions.assertEquals(cancelBefore, cancelTbl.getVisibleVersion());

                // Non-Cloud Rollup: finish + replay + legacy 0L
                Database rollupMasterDb = createSimpleDb();
                OlapTable rollupMasterTbl = (OlapTable) rollupMasterDb.getTableNullable(CatalogTestUtil.testTableId1);
                long rBefore = rollupMasterTbl.getVisibleVersion();
                RollupJobV2 rollupJob = prepareRollupJob(rollupMasterTbl, false);
                Mockito.reset(editLog);
                stubCatalogDb(catalog, rollupMasterDb);
                rollupJob.runRunningJob();
                Assertions.assertEquals(rBefore + 1, rollupMasterTbl.getVisibleVersion());
                ArgumentCaptor<AlterJobV2> rCap = ArgumentCaptor.forClass(AlterJobV2.class);
                Mockito.verify(editLog).logAlterJob(rCap.capture());
                AlterJobV2 rReplayed = roundTrip(rCap.getValue(), AlterJobV2::read);

                Database rollupFollowerDb = createSimpleDb();
                OlapTable rollupFollowerTbl =
                        (OlapTable) rollupFollowerDb.getTableNullable(CatalogTestUtil.testTableId1);
                RollupJobV2 rFollowerJob = prepareRollupJob(rollupFollowerTbl, false);
                stubCatalogDb(catalog, rollupFollowerDb);
                rFollowerJob.replay(rReplayed);
                Assertions.assertEquals(rBefore + 1, rollupFollowerTbl.getVisibleVersion());

                Database rLegacyDb = createSimpleDb();
                OlapTable rLegacyTbl = (OlapTable) rLegacyDb.getTableNullable(CatalogTestUtil.testTableId1);
                rLegacyTbl.updateVisibleVersionAndTime(7L, 7000L);
                RollupJobV2 rLegacyJob = prepareRollupJob(rLegacyTbl, false);
                RollupJobV2 rLegacyLog = prepareRollupJob(
                        createSimpleDb().getOlapTableOrDdlException(CatalogTestUtil.testTable1), false);
                rLegacyLog.setJobState(AlterJobV2.JobState.FINISHED);
                stubCatalogDb(catalog, rLegacyDb);
                rLegacyJob.replay(rLegacyLog);
                Assertions.assertEquals(7L, rLegacyTbl.getVisibleVersion());
            }
        });

        // Cloud SchemaChange & Rollup: commitMaterializedIndex(..., false, true) -> cache + pushVersionAsync
        withMode("test_cloud_unique_id", true, () -> {
            for (boolean isSchemaChange : new boolean[] {true, false}) {
                Database db = createSimpleDb();
                OlapTable spyTbl = Mockito.spy((OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1));
                Database spyDb = Mockito.spy(db);
                Mockito.doReturn(spyTbl).when(spyDb).getTableNullable(CatalogTestUtil.testTableId1);
                Mockito.doReturn(spyTbl).when(spyDb).getTableOrMetaException(
                        CatalogTestUtil.testTableId1, TableIf.TableType.OLAP);

                AlterJobV2 job = isSchemaChange
                        ? prepareSchemaChangeJob(spyTbl, true)
                        : prepareRollupJob(spyTbl, true);
                long expectedVer = isSchemaChange ? 42L : 77L;

                CloudEnv cloudEnv = Mockito.mock(CloudEnv.class);
                CloudFEVersionSynchronizer sync = Mockito.mock(CloudFEVersionSynchronizer.class);
                Mockito.when(cloudEnv.getCloudFEVersionSynchronizer()).thenReturn(sync);
                Mockito.when(cloudEnv.getEditLog()).thenReturn(Mockito.mock(EditLog.class));
                Mockito.when(cloudEnv.getGroupCommitManager()).thenReturn(Mockito.mock(GroupCommitManager.class));
                Mockito.when(cloudEnv.getAnalysisManager()).thenReturn(Mockito.mock(AnalysisManager.class));
                CloudInternalCatalog cloudCatalog = Mockito.mock(CloudInternalCatalog.class);
                Mockito.when(cloudEnv.getInternalCatalog()).thenReturn(cloudCatalog);
                stubCatalogDb(cloudCatalog, spyDb);
                Mockito.when(cloudCatalog.commitMaterializedIndex(
                        Mockito.eq(CatalogTestUtil.testDbId1), Mockito.eq(CatalogTestUtil.testTableId1),
                        Mockito.anyList(), Mockito.isNull(), Mockito.eq(false), Mockito.eq(true)))
                        .thenReturn(expectedVer);

                try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                        MockedStatic<CloudTabletStatMgr> statStatic = Mockito.mockStatic(CloudTabletStatMgr.class)) {
                    envStatic.when(Env::getCurrentEnv).thenReturn(cloudEnv);
                    envStatic.when(Env::getCurrentInternalCatalog).thenReturn(cloudCatalog);
                    envStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));
                    statStatic.when(CloudTabletStatMgr::getInstance)
                            .thenReturn(Mockito.mock(CloudTabletStatMgr.class));

                    job.runRunningJob();
                    Mockito.verify(cloudCatalog).commitMaterializedIndex(
                            Mockito.eq(CatalogTestUtil.testDbId1), Mockito.eq(CatalogTestUtil.testTableId1),
                            Mockito.anyList(), Mockito.isNull(), Mockito.eq(false), Mockito.eq(true));
                    Mockito.verify(spyTbl).setCachedTableVersion(expectedVer);
                    Mockito.verify(sync).pushVersionAsync(CatalogTestUtil.testDbId1, spyTbl, expectedVer);
                }
            }
        });
    }

    // ==================== 2. BUILD INDEX ====================

    @Test
    public void testBuildIndexNonCloudAndCloud() throws Exception {
        // Non-Cloud: multi-partition tail finish, predecessor finish + tail cancel, dropOp, all cancel, legacy 0L
        withMode("", false, () -> {
            Database masterDb = createSimpleDb();
            OlapTable masterTbl = (OlapTable) masterDb.getTableNullable(CatalogTestUtil.testTableId1);
            long before = masterTbl.getVisibleVersion();

            SchemaChangeHandler handler = new SchemaChangeHandler();
            EditLog editLog = Mockito.mock(EditLog.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            stubCatalogDb(catalog, masterDb);
            Env env = mockEnv(editLog, catalog);
            Mockito.when(env.getSchemaChangeHandler()).thenReturn(handler);
            GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            Mockito.when(txnMgr.getNextTransactionId()).thenReturn(100L);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                envStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(txnMgr);
                envStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));

                // 3-partition batch: only tail advances + Follower replay
                IndexChangeJob j1 = createRunningIndexJob(1001L, masterTbl, false);
                IndexChangeJob j2 = createRunningIndexJob(1002L, masterTbl, false);
                IndexChangeJob j3 = createRunningIndexJob(1003L, masterTbl, false);
                handler.indexChangeJobs.put(j1.getJobId(), j1);
                handler.indexChangeJobs.put(j2.getJobId(), j2);
                handler.indexChangeJobs.put(j3.getJobId(), j3);
                j1.runRunningJob();
                Assertions.assertEquals(before, masterTbl.getVisibleVersion());
                j2.runRunningJob();
                Assertions.assertEquals(before, masterTbl.getVisibleVersion());
                j3.runRunningJob();
                Assertions.assertEquals(before + 1, masterTbl.getVisibleVersion());

                ArgumentCaptor<IndexChangeJob> cap = ArgumentCaptor.forClass(IndexChangeJob.class);
                Mockito.verify(editLog, Mockito.times(3)).logIndexChangeJob(cap.capture());
                IndexChangeJob tailLog = roundTrip(cap.getAllValues().get(2), IndexChangeJob::read);
                Database followerDb = createSimpleDb();
                OlapTable followerTbl = (OlapTable) followerDb.getTableNullable(CatalogTestUtil.testTableId1);
                stubCatalogDb(catalog, followerDb);
                createRunningIndexJob(1003L, followerTbl, false).replay(tailLog);
                Assertions.assertEquals(before + 1, followerTbl.getVisibleVersion());

                // Predecessor finished + tail cancelled still advances and replays CANCELLED
                stubCatalogDb(catalog, masterDb);
                Mockito.reset(editLog);
                IndexChangeJob p1 = createRunningIndexJob(3001L, masterTbl, false);
                IndexChangeJob p2 = createRunningIndexJob(3002L, masterTbl, false);
                handler.indexChangeJobs.put(p1.getJobId(), p1);
                handler.indexChangeJobs.put(p2.getJobId(), p2);
                p1.runRunningJob();
                Assertions.assertEquals(before + 1, masterTbl.getVisibleVersion());
                Assertions.assertTrue(p2.cancelImpl("tail failed"));
                Assertions.assertEquals(before + 2, masterTbl.getVisibleVersion());

                ArgumentCaptor<IndexChangeJob> cCap = ArgumentCaptor.forClass(IndexChangeJob.class);
                Mockito.verify(editLog, Mockito.times(2)).logIndexChangeJob(cCap.capture());
                stubCatalogDb(catalog, followerDb);
                createRunningIndexJob(3002L, followerTbl, false)
                        .replay(roundTrip(cCap.getAllValues().get(1), IndexChangeJob::read));
                Assertions.assertEquals(before + 2, followerTbl.getVisibleVersion());

                // DROP INDEX (isDropOp=true) and all-cancelled batch do not advance; legacy 0L guard
                stubCatalogDb(catalog, masterDb);
                IndexChangeJob dropJob = createRunningIndexJob(4001L, masterTbl, true);
                handler.indexChangeJobs.put(dropJob.getJobId(), dropJob);
                dropJob.runRunningJob();
                Assertions.assertEquals(before + 2, masterTbl.getVisibleVersion());

                IndexChangeJob c1 = createRunningIndexJob(4003L, masterTbl, false);
                IndexChangeJob c2 = createRunningIndexJob(4004L, masterTbl, false);
                handler.indexChangeJobs.put(c1.getJobId(), c1);
                handler.indexChangeJobs.put(c2.getJobId(), c2);
                Assertions.assertTrue(c1.cancelImpl("fail 1"));
                Assertions.assertTrue(c2.cancelImpl("fail 2"));
                Assertions.assertEquals(before + 2, masterTbl.getVisibleVersion());

                masterTbl.updateVisibleVersionAndTime(9L, 9000L);
                for (IndexChangeJob.JobState st : new IndexChangeJob.JobState[] {
                        IndexChangeJob.JobState.FINISHED, IndexChangeJob.JobState.CANCELLED}) {
                    IndexChangeJob legacy = createRunningIndexJob(4005L, masterTbl, false);
                    legacy.setJobState(st);
                    createRunningIndexJob(4005L, masterTbl, false).replay(legacy);
                    Assertions.assertEquals(9L, masterTbl.getVisibleVersion());
                }
            }
        });

        // Cloud: multi-partition BUILD INDEX calls updateCloudTableVersion once on tail finish
        withMode("test_cloud_unique_id", false, () -> {
            Database db = createSimpleDb();
            OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            SchemaChangeHandler handler = new SchemaChangeHandler();
            CloudInternalCatalog cloudCatalog = Mockito.mock(CloudInternalCatalog.class);
            stubCatalogDb(cloudCatalog, db);
            Mockito.when(cloudCatalog.updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl)).thenReturn(true);
            Env env = mockEnv(Mockito.mock(EditLog.class), cloudCatalog);
            Mockito.when(env.getSchemaChangeHandler()).thenReturn(handler);
            GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            Mockito.when(txnMgr.getNextTransactionId()).thenReturn(200L);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(cloudCatalog);
                envStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(txnMgr);
                envStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));

                IndexChangeJob j1 = createRunningIndexJob(2001L, tbl, false);
                IndexChangeJob j2 = createRunningIndexJob(2002L, tbl, false);
                handler.indexChangeJobs.put(j1.getJobId(), j1);
                handler.indexChangeJobs.put(j2.getJobId(), j2);
                j1.runRunningJob();
                Mockito.verify(cloudCatalog, Mockito.never()).updateCloudTableVersion(Mockito.anyLong(), Mockito.any());
                j2.runRunningJob();
                Mockito.verify(cloudCatalog, Mockito.times(1)).updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl);
            }
        });
    }

    // ==================== 3. REPLACE TABLE ====================

    @Test
    public void testReplaceTableNonCloudAndCloud() throws Exception {
        // Non-Cloud swap=true (both tables + replay + legacy 0L) & swap=false (surviving table + replay)
        withMode("", FeConstants.runningUnitTest, () -> {
            Database masterDb = createTwoTableDb();
            OlapTable origTbl = (OlapTable) masterDb.getTableNullable(CatalogTestUtil.testTableId1);
            OlapTable newTbl = (OlapTable) masterDb.getTableNullable(SECOND_TABLE_ID);
            long origBefore = origTbl.getVisibleVersion();
            long newBefore = newTbl.getVisibleVersion();

            Database followerDb = createTwoTableDb();
            OlapTable fOrig = (OlapTable) followerDb.getTableNullable(CatalogTestUtil.testTableId1);
            OlapTable fNew = (OlapTable) followerDb.getTableNullable(SECOND_TABLE_ID);

            Database legacyDb = createTwoTableDb();
            OlapTable lOrig = (OlapTable) legacyDb.getTableNullable(CatalogTestUtil.testTableId1);
            OlapTable lNew = (OlapTable) legacyDb.getTableNullable(SECOND_TABLE_ID);
            lOrig.updateVisibleVersionAndTime(5L, 5000L);
            lNew.updateVisibleVersionAndTime(6L, 6000L);

            EditLog editLog = Mockito.mock(EditLog.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            stubCatalogDb(catalog, masterDb);
            Env env = mockEnv(editLog, catalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                envStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));

                Alter alter = new Alter();
                alter.processReplaceTable(masterDb, origTbl, newTbl.getName(), true, false);
                Assertions.assertEquals(origBefore + 1, origTbl.getVisibleVersion());
                Assertions.assertEquals(newBefore + 1, newTbl.getVisibleVersion());
                ArgumentCaptor<ReplaceTableOperationLog> cap = ArgumentCaptor.forClass(ReplaceTableOperationLog.class);
                Mockito.verify(editLog).logReplaceTable(cap.capture());
                Mockito.when(catalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(followerDb);
                alter.replayReplaceTable(ReplaceTableOperationLog.fromJson(cap.getValue().toJson()));
                Assertions.assertEquals(origBefore + 1, fOrig.getVisibleVersion());
                Assertions.assertEquals(newBefore + 1, fNew.getVisibleVersion());

                // Legacy 0L JSON
                ReplaceTableOperationLog legacyLog = new ReplaceTableOperationLog(CatalogTestUtil.testDbId1,
                        lOrig.getId(), lOrig.getName(), lNew.getId(), lNew.getName(), true, false);
                Mockito.when(catalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(legacyDb);
                alter.replayReplaceTable(ReplaceTableOperationLog.fromJson(legacyLog.toJson()));
                Assertions.assertEquals(5L, lOrig.getVisibleVersion());
                Assertions.assertEquals(6L, lNew.getVisibleVersion());

                // swap=false advances surviving table only
                Database noSwapMaster = createTwoTableDb();
                OlapTable nsOrig = (OlapTable) noSwapMaster.getTableNullable(CatalogTestUtil.testTableId1);
                OlapTable nsNew = (OlapTable) noSwapMaster.getTableNullable(SECOND_TABLE_ID);
                Database noSwapFollower = createTwoTableDb();
                OlapTable nsfNew = (OlapTable) noSwapFollower.getTableNullable(SECOND_TABLE_ID);
                Mockito.reset(editLog);
                stubCatalogDb(catalog, noSwapMaster);
                alter.processReplaceTable(noSwapMaster, nsOrig, nsNew.getName(), false, true);
                Assertions.assertEquals(newBefore + 1, nsNew.getVisibleVersion());
                ArgumentCaptor<ReplaceTableOperationLog> nsCap =
                        ArgumentCaptor.forClass(ReplaceTableOperationLog.class);
                Mockito.verify(editLog).logReplaceTable(nsCap.capture());
                Mockito.when(catalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(noSwapFollower);
                alter.replayReplaceTable(ReplaceTableOperationLog.fromJson(nsCap.getValue().toJson()));
                Assertions.assertEquals(newBefore + 1, nsfNew.getVisibleVersion());
            }
        });

        // Cloud swap=true batch RPC + 0L EditLog
        withMode("test_cloud_unique_id", FeConstants.runningUnitTest, () -> {
            Database db = createTwoTableDb();
            OlapTable origTbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            OlapTable newTbl = (OlapTable) db.getTableNullable(SECOND_TABLE_ID);
            EditLog editLog = Mockito.mock(EditLog.class);
            CloudInternalCatalog cloudCatalog = Mockito.mock(CloudInternalCatalog.class);
            stubCatalogDb(cloudCatalog, db);
            Mockito.when(cloudCatalog.updateCloudTableVersion(CatalogTestUtil.testDbId1, origTbl, newTbl))
                    .thenReturn(true);
            Env env = mockEnv(editLog, cloudCatalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(cloudCatalog);
                envStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));

                new Alter().processReplaceTable(db, origTbl, newTbl.getName(), true, false);
                Mockito.verify(cloudCatalog).updateCloudTableVersion(CatalogTestUtil.testDbId1, origTbl, newTbl);
                ArgumentCaptor<ReplaceTableOperationLog> cap = ArgumentCaptor.forClass(ReplaceTableOperationLog.class);
                Mockito.verify(editLog).logReplaceTable(cap.capture());
                Assertions.assertEquals(0L, cap.getValue().getOrigTblVersion());
                Assertions.assertEquals(0L, cap.getValue().getNewTblVersion());
            }
        });
    }

    // ==================== 4. Light Schema Change & DROP ROLLUP ====================

    @Test
    public void testLightSchemaChangeAndDropRollupNonCloudAndCloud() throws Exception {
        // Non-Cloud Light SC (columns + inverted index) + DROP ROLLUP (single + batch)
        withMode("", false, () -> {
            Database masterDb = createTwoTableDb();
            OlapTable masterTbl = (OlapTable) masterDb.getTableNullable(CatalogTestUtil.testTableId1);
            long beforeVer = masterTbl.getVisibleVersion();
            Database followerDb = createTwoTableDb();
            OlapTable followerTbl = (OlapTable) followerDb.getTableNullable(CatalogTestUtil.testTableId1);

            EditLog editLog = Mockito.mock(EditLog.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            stubCatalogDb(catalog, masterDb);
            Env env = mockEnv(editLog, catalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                envStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));

                SchemaChangeHandler scHandler = new SchemaChangeHandler();
                LinkedList<Column> newCols = new LinkedList<>(masterTbl.getBaseSchema());
                Column extraCol = new Column("v_add", Type.INT, false, null, true, null, "");
                extraCol.setUniqueId(100);
                newCols.add(extraCol);
                Map<Long, LinkedList<Column>> schemaMap = new HashMap<>();
                schemaMap.put(masterTbl.getBaseIndexId(), newCols);

                scHandler.modifyTableLightSchemaChange("", masterDb, masterTbl, schemaMap,
                        Collections.emptyList(), null, false, 5001L, false, Collections.emptyMap());
                Assertions.assertEquals(beforeVer + 1, masterTbl.getVisibleVersion());
                ArgumentCaptor<TableAddOrDropColumnsInfo> colCap =
                        ArgumentCaptor.forClass(TableAddOrDropColumnsInfo.class);
                Mockito.verify(editLog).logModifyTableAddOrDropColumns(colCap.capture());
                Mockito.when(catalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(followerDb);
                scHandler.replayModifyTableLightSchemaChange(
                        roundTrip(colCap.getValue(), TableAddOrDropColumnsInfo::read));
                Assertions.assertEquals(beforeVer + 1, followerTbl.getVisibleVersion());

                Index invIdx = new Index(6001L, "idx_v_add", Collections.singletonList("v_add"),
                        IndexType.INVERTED, Collections.emptyMap(), "");
                List<Index> newIndexes = Collections.singletonList(invIdx);
                Map<Long, LinkedList<Column>> idxMap = new HashMap<>();
                idxMap.put(masterTbl.getBaseIndexId(), new LinkedList<>(masterTbl.getBaseSchema()));
                scHandler.modifyTableLightSchemaChange("", masterDb, masterTbl, idxMap,
                        newIndexes, newIndexes, false, 5002L, false, Collections.emptyMap());
                Assertions.assertEquals(beforeVer + 2, masterTbl.getVisibleVersion());
                ArgumentCaptor<TableAddOrDropInvertedIndicesInfo> idxCap =
                        ArgumentCaptor.forClass(TableAddOrDropInvertedIndicesInfo.class);
                Mockito.verify(editLog).logModifyTableAddOrDropInvertedIndices(idxCap.capture());
                scHandler.replayModifyTableAddOrDropInvertedIndices(
                        roundTrip(idxCap.getValue(), TableAddOrDropInvertedIndicesInfo::read));
                Assertions.assertEquals(beforeVer + 2, followerTbl.getVisibleVersion());

                // Single & Batch DROP ROLLUP
                Database rMasterDb = createTableWithRollups();
                OlapTable rMasterTbl = (OlapTable) rMasterDb.getTableNullable(CatalogTestUtil.testTableId1);
                long rBefore = rMasterTbl.getVisibleVersion();
                Database rFollowerDb = createTableWithRollups();
                OlapTable rFollowerTbl = (OlapTable) rFollowerDb.getTableNullable(CatalogTestUtil.testTableId1);
                Mockito.when(catalog.getDbOrDdlException(Mockito.anyString())).thenReturn(rMasterDb);
                Mockito.when(catalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(rFollowerDb);

                MaterializedViewHandler mvHandler = new MaterializedViewHandler();
                DropMaterializedViewCommand dropCmd = Mockito.mock(DropMaterializedViewCommand.class);
                Mockito.when(dropCmd.getMvName()).thenReturn("r_" + ROLLUP_ID_1);
                Mockito.when(dropCmd.isIfExists()).thenReturn(false);
                mvHandler.processDropMaterializedView(dropCmd, rMasterDb, rMasterTbl);
                Assertions.assertEquals(rBefore + 1, rMasterTbl.getVisibleVersion());
                ArgumentCaptor<DropInfo> dropCap = ArgumentCaptor.forClass(DropInfo.class);
                Mockito.verify(editLog).logDropRollup(dropCap.capture());
                mvHandler.replayDropRollup(roundTrip(dropCap.getValue(), DropInfo::read), env);
                Assertions.assertEquals(rBefore + 1, rFollowerTbl.getVisibleVersion());

                DropRollupOp dropOp = Mockito.mock(DropRollupOp.class);
                Mockito.when(dropOp.getRollupName()).thenReturn("r_" + ROLLUP_ID_2);
                mvHandler.processBatchDropRollup(Collections.singletonList((AlterOp) dropOp), rMasterDb, rMasterTbl);
                Assertions.assertEquals(rBefore + 2, rMasterTbl.getVisibleVersion());
                ArgumentCaptor<BatchDropInfo> batchCap = ArgumentCaptor.forClass(BatchDropInfo.class);
                Mockito.verify(editLog).logBatchDropRollup(batchCap.capture());
                BatchDropInfo batchReplayed = roundTrip(batchCap.getValue(), BatchDropInfo::read);
                Assertions.assertEquals(rBefore + 2, batchReplayed.getTableVersion());
                DropInfo itemInfo = new DropInfo(batchReplayed.getDbId(), batchReplayed.getTableId(),
                        batchReplayed.getTableName(), ROLLUP_ID_2, "r_" + ROLLUP_ID_2, false, false, 0);
                itemInfo.setTableVersion(batchReplayed.getTableVersion(), batchReplayed.getTableVersionTime());
                mvHandler.replayDropRollup(itemInfo, env);
                Assertions.assertEquals(rBefore + 2, rFollowerTbl.getVisibleVersion());
            }
        });

        // Cloud Light SC + Cloud DROP ROLLUP (0L EditLog, never RPC on replay)
        withMode("test_cloud_unique_id", false, () -> {
            Database scDb = createTwoTableDb();
            OlapTable scTbl = (OlapTable) scDb.getTableNullable(CatalogTestUtil.testTableId1);
            Database db = createTableWithRollups();
            OlapTable tbl = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            Database followerDb = createTableWithRollups();
            EditLog editLog = Mockito.mock(EditLog.class);
            CloudInternalCatalog cloudCatalog = Mockito.mock(CloudInternalCatalog.class);
            Mockito.when(cloudCatalog.getDbOrDdlException(Mockito.anyString())).thenReturn(db);
            Mockito.when(cloudCatalog.getDbOrMetaException(CatalogTestUtil.testDbId1)).thenReturn(followerDb);
            Mockito.when(cloudCatalog.updateCloudTableVersion(Mockito.eq(CatalogTestUtil.testDbId1), Mockito.any()))
                    .thenReturn(true);
            Env env = mockEnv(editLog, cloudCatalog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(cloudCatalog);
                envStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));

                LinkedList<Column> newCols = new LinkedList<>(scTbl.getBaseSchema());
                Column extraCol = new Column("v_cloud", Type.INT, false, null, true, null, "");
                extraCol.setUniqueId(101);
                newCols.add(extraCol);
                Map<Long, LinkedList<Column>> schemaMap = new HashMap<>();
                schemaMap.put(scTbl.getBaseIndexId(), newCols);
                new SchemaChangeHandler().modifyTableLightSchemaChange("", scDb, scTbl, schemaMap,
                        Collections.emptyList(), null, false, 5003L, false, Collections.emptyMap());
                Mockito.verify(cloudCatalog, Mockito.times(1))
                        .updateCloudTableVersion(CatalogTestUtil.testDbId1, scTbl);
                ArgumentCaptor<TableAddOrDropColumnsInfo> colCap =
                        ArgumentCaptor.forClass(TableAddOrDropColumnsInfo.class);
                Mockito.verify(editLog).logModifyTableAddOrDropColumns(colCap.capture());
                Assertions.assertEquals(0L, colCap.getValue().getTableVersion());

                MaterializedViewHandler mvHandler = new MaterializedViewHandler();
                DropMaterializedViewCommand dropCmd = Mockito.mock(DropMaterializedViewCommand.class);
                Mockito.when(dropCmd.getMvName()).thenReturn("r_" + ROLLUP_ID_1);
                Mockito.when(dropCmd.isIfExists()).thenReturn(false);
                mvHandler.processDropMaterializedView(dropCmd, db, tbl);
                ArgumentCaptor<DropInfo> dropCap = ArgumentCaptor.forClass(DropInfo.class);
                Mockito.verify(editLog).logDropRollup(dropCap.capture());
                Assertions.assertEquals(0L, dropCap.getValue().getTableVersion());

                // Replay on follower must NOT trigger updateCloudTableVersion
                mvHandler.replayDropRollup(dropCap.getValue(), env);
                Mockito.verify(cloudCatalog, Mockito.times(1))
                        .updateCloudTableVersion(CatalogTestUtil.testDbId1, tbl);
            }
        });
    }
}
