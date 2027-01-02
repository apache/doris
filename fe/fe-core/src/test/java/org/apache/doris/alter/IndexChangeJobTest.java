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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Partition.PartitionState;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.info.PartitionNamesInfo;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.CountingDataOutputStream;
import org.apache.doris.nereids.trees.plans.commands.CancelAlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AlterOp;
import org.apache.doris.nereids.trees.plans.commands.info.BuildIndexOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateIndexOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropIndexOp;
import org.apache.doris.nereids.trees.plans.commands.info.IndexDefinition;
import org.apache.doris.persist.meta.MetaPersistMethod;
import org.apache.doris.persist.meta.PersistMetaModules;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTaskType;
import org.apache.doris.transaction.FakeTransactionIDGenerator;
import org.apache.doris.transaction.GlobalTransactionMgr;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class IndexChangeJobTest {

    private static String fileName = "./IndexChangeJobTest";

    private static FakeEditLog fakeEditLog;
    private static FakeEnv fakeEnv;
    private static FakeTransactionIDGenerator fakeTransactionIDGenerator;
    private static GlobalTransactionMgr masterTransMgr;
    private static GlobalTransactionMgr slaveTransMgr;
    private static Env masterEnv;
    private static Env slaveEnv;

    private static ConnectContext ctx;
    private MockedStatic<ConnectContext> mockedConnectContext;

    @BeforeEach
    public void setUp()
            throws InstantiationException, IllegalAccessException, IllegalArgumentException, InvocationTargetException,
            NoSuchMethodException, SecurityException, UserException {
        FakeEnv.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        fakeEditLog = new FakeEditLog();
        fakeEnv = new FakeEnv();
        fakeTransactionIDGenerator = new FakeTransactionIDGenerator();
        masterEnv = CatalogTestUtil.createTestCatalog();
        slaveEnv = CatalogTestUtil.createTestCatalog();
        masterTransMgr = (GlobalTransactionMgr) masterEnv.getGlobalTransactionMgr();
        masterTransMgr.setEditLog(masterEnv.getEditLog());
        slaveTransMgr = (GlobalTransactionMgr) slaveEnv.getGlobalTransactionMgr();
        slaveTransMgr.setEditLog(slaveEnv.getEditLog());
        // Initialize ConnectContext
        ctx = new ConnectContext();
        mockedConnectContext = Mockito.mockStatic(ConnectContext.class);
        mockedConnectContext.when(ConnectContext::get).thenReturn(ctx);
        FeConstants.runningUnitTest = true;
        AgentTaskQueue.clearAllTasks();
    }

    @AfterEach
    public void tearDown() {
        if (mockedConnectContext != null) {
            mockedConnectContext.close();
        }
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        if (fakeTransactionIDGenerator != null) {
            fakeTransactionIDGenerator.close();
        }
    }

    @Test
    public void testCreateIndexIndexChange() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        createIndexOp.validate(new ConnectContext());
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assertions.assertEquals(0, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());
        Assertions.assertEquals(olapTable.getIndexes().size(), 1);
        Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
    }

    @Test
    public void testBuildIndexIndexChange() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableNameInfo = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexClause = new CreateIndexOp(tableNameInfo, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexClause.validate(connectContext);
        alterOps.add(createIndexClause);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(olapTable.getIndexes().size(), 1);
        Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterOps.clear();
        BuildIndexOp buildIndexClause = new BuildIndexOp(tableNameInfo, indexName, null, false);
        buildIndexClause.validate(connectContext);
        alterOps.add(buildIndexClause);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());
    }

    // Creates a fresh db holding the dup table (which owns VARCHAR columns) and puts one
    // INVERTED index on its first VARCHAR column. Returns that table. The index carries the
    // given parser property, so callers can build both a parsed and a parser-none index.
    private OlapTable createDupTableWithInvertedIndex(String indexName, String parser) throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        Database db = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);
        masterEnv.unprotectCreateDb(db);
        CatalogTestUtil.createDupTable(db);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId2);
        Map<String, String> properties = Maps.newHashMap();
        if (parser != null) {
            properties.put("parser", parser);
        }
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(2).getName()),
                "INVERTED", properties, "snii build index test");
        TableNameInfo tableNameInfo = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        CreateIndexOp createIndexOp = new CreateIndexOp(tableNameInfo, indexDefinition, false);
        createIndexOp.validate(new ConnectContext());
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        alterOps.add(createIndexOp);
        Env.getCurrentEnv().getSchemaChangeHandler().process(alterOps, db, olapTable);
        Assertions.assertEquals(1, olapTable.getIndexes().size());
        return olapTable;
    }

    @Test
    public void testBuildIndexAdmittedForSniiNamedIndex() throws UserException {
        String indexName = "snii_named_index";
        OlapTable olapTable = createDupTableWithInvertedIndex(indexName, "english");
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        TableNameInfo tableNameInfo = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        TInvertedIndexFileStorageFormat originalFormat = olapTable.getInvertedIndexFileStorageFormat();
        try {
            olapTable.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.SNII);
            BuildIndexOp buildIndexOp = new BuildIndexOp(tableNameInfo, indexName, null, false);
            buildIndexOp.validate(new ConnectContext());
            Assertions.assertEquals(indexName, buildIndexOp.getIndex().getIndexName());
            ArrayList<AlterOp> alterOps = new ArrayList<>();
            alterOps.add(buildIndexOp);
            schemaChangeHandler.process(alterOps, db, olapTable);
            Assertions.assertEquals(1, schemaChangeHandler.getIndexChangeJobs().size());
        } finally {
            olapTable.setInvertedIndexFileStorageFormat(originalFormat);
        }
    }

    @Test
    public void testBuildIndexAdmittedForSniiParsedIndexInCloudMode() throws UserException {
        String indexName = "snii_cloud_parsed_index";
        OlapTable olapTable = createDupTableWithInvertedIndex(indexName, "english");
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        TableNameInfo tableNameInfo = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        TInvertedIndexFileStorageFormat originalFormat = olapTable.getInvertedIndexFileStorageFormat();
        String originalCloudUniqueId = Config.cloud_unique_id;
        try {
            olapTable.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.SNII);
            Config.cloud_unique_id = "test_cloud_snii_build_index";
            // Cloud mode takes no index name: it builds every index of the table.
            BuildIndexOp buildIndexOp = new BuildIndexOp(tableNameInfo, null, null, false);
            buildIndexOp.validate(new ConnectContext());
            Assertions.assertEquals(indexName, buildIndexOp.getIndex().getIndexName());
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
            olapTable.setInvertedIndexFileStorageFormat(originalFormat);
        }
    }

    @Test
    public void testBuildIndexStillRejectedForParsedIndexInCloudModeWithoutSnii() throws UserException {
        String indexName = "v3_cloud_parsed_index";
        OlapTable olapTable = createDupTableWithInvertedIndex(indexName, "english");
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        TableNameInfo tableNameInfo = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        TInvertedIndexFileStorageFormat originalFormat = olapTable.getInvertedIndexFileStorageFormat();
        String originalCloudUniqueId = Config.cloud_unique_id;
        try {
            olapTable.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V3);
            Config.cloud_unique_id = "test_cloud_v3_build_index";
            BuildIndexOp buildIndexOp = new BuildIndexOp(tableNameInfo, null, null, false);
            buildIndexOp.validate(new ConnectContext());
            Assertions.fail("a parsed non-SNII inverted index still needs no explicit build in cloud mode");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("index is not needed to build"));
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
            olapTable.setInvertedIndexFileStorageFormat(originalFormat);
        }
    }

    @Test
    public void testBuildIndexForSniiReachesGenericPartitionValidation() throws UserException {
        String indexName = "snii_partition_index";
        OlapTable olapTable = createDupTableWithInvertedIndex(indexName, "english");
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        TableNameInfo tableNameInfo = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        TInvertedIndexFileStorageFormat originalFormat = olapTable.getInvertedIndexFileStorageFormat();
        try {
            olapTable.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.SNII);
            PartitionNamesInfo partitionNamesInfo = new PartitionNamesInfo(false,
                    Lists.newArrayList(CatalogTestUtil.testPartition2));
            BuildIndexOp buildIndexOp = new BuildIndexOp(tableNameInfo, indexName, partitionNamesInfo, false);
            buildIndexOp.validate(new ConnectContext());
            Assertions.fail("partitions on a non-partitioned table must be rejected");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("is not partitioned, cannot build index with partitions"));
        } finally {
            olapTable.setInvertedIndexFileStorageFormat(originalFormat);
        }
    }

    @Test
    public void testDropIndexIndexChange() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(olapTable.getIndexes().size(), 1);
        Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterOps.clear();
        DropIndexOp dropIndexOp = new DropIndexOp(indexName, false, tableName, false);
        dropIndexOp.validate(connectContext);
        alterOps.add(dropIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());
        Assertions.assertEquals(olapTable.getIndexes().size(), 0);
    }

    @Test
    // start a build index job, then normally finish it
    public void testBuildIndexIndexChangeNormal() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableNameInfo = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableNameInfo, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(olapTable.getIndexes().size(), 1);
        Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterOps.clear();
        BuildIndexOp buildIndexOp = new BuildIndexOp(tableNameInfo, indexName, null, false);
        buildIndexOp.validate(new ConnectContext());
        alterOps.add(buildIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assertions.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    // start a drop index job, then normally finish it
    public void testDropIndexIndexChangeNormal() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(olapTable.getIndexes().size(), 1);
        Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterOps.clear();
        DropIndexOp dropIndexOp = new DropIndexOp(indexName, false, tableName, false);
        dropIndexOp.validate(connectContext);
        alterOps.add(dropIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assertions.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    public void testCancelBuildIndexIndexChangeNormal() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(olapTable.getIndexes().size(), 1);
        Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterOps.clear();
        BuildIndexOp buildIndexOp = new BuildIndexOp(tableName, indexName, null, false);
        buildIndexOp.validate(connectContext);
        alterOps.add(buildIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
    }

    @Test
    public void testBuildIndexIndexChangeWhileTableNotStable() throws  Exception {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        olapTable.setState(OlapTableState.SCHEMA_CHANGE);
        DdlException e = Assertions.assertThrows(DdlException.class, () -> {
            schemaChangeHandler.process(alterOps, db, olapTable);

            olapTable.setState(OlapTableState.NORMAL);
            schemaChangeHandler.process(alterOps, db, olapTable);
            Assertions.assertEquals(olapTable.getIndexes().size(), 1);
            Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
            alterOps.clear();
            BuildIndexOp buildIndexOp = new BuildIndexOp(tableName, indexName, null, false);
            buildIndexOp.validate(connectContext);
            alterOps.add(buildIndexOp);
            schemaChangeHandler.process(alterOps, db, olapTable);
            Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
            Assertions.assertEquals(1, indexChangeJobMap.size());
            Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

            IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
            Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

            Partition testPartition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
            MaterializedIndex baseIndex = testPartition.getBaseIndex();
            Assertions.assertEquals(IndexState.NORMAL, baseIndex.getState());
            Assertions.assertEquals(PartitionState.NORMAL, testPartition.getState());
            Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

            Tablet baseTablet = baseIndex.getTablets().get(0);
            List<Replica> replicas = baseTablet.getReplicas();
            Replica replica2 = replicas.get(1);

            Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
            // run waiting txn job, set replica2 to clone
            replica2.setState(Replica.ReplicaState.CLONE);
            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());

            // rerun waiting txn job, set replica2 to normal
            replica2.setState(Replica.ReplicaState.NORMAL);
            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
            Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);

            // run running job
            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

            // finish alter tasks
            List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
            Assertions.assertEquals(3, tasks.size());
            for (AgentTask agentTask : tasks) {
                agentTask.setFinished(true);
            }

            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
        });
        Assertions.assertTrue(e.getMessage().contains("errCode = 2, detailMessage = Table[testTable1]'s state(SCHEMA_CHANGE) is not NORMAL. Do not allow doing ALTER ops"),
                "unexpected message: " + e.getMessage());
    }

    @Test
    public void testDropIndexIndexChangeWhileTableNotStable() throws  Exception {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        olapTable.setState(OlapTableState.SCHEMA_CHANGE);
        DdlException e = Assertions.assertThrows(DdlException.class, () -> {
            schemaChangeHandler.process(alterOps, db, olapTable);

            olapTable.setState(OlapTableState.NORMAL);
            schemaChangeHandler.process(alterOps, db, olapTable);
            Assertions.assertEquals(olapTable.getIndexes().size(), 1);
            Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
            alterOps.clear();
            DropIndexOp dropIndexOp = new DropIndexOp(indexName, false, tableName, false);
            dropIndexOp.validate(connectContext);
            alterOps.add(dropIndexOp);
            schemaChangeHandler.process(alterOps, db, olapTable);
            Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
            Assertions.assertEquals(1, indexChangeJobMap.size());
            Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

            IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
            Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

            Partition testPartition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
            MaterializedIndex baseIndex = testPartition.getBaseIndex();
            Assertions.assertEquals(IndexState.NORMAL, baseIndex.getState());
            Assertions.assertEquals(PartitionState.NORMAL, testPartition.getState());
            Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

            Tablet baseTablet = baseIndex.getTablets().get(0);
            List<Replica> replicas = baseTablet.getReplicas();
            Replica replica2 = replicas.get(1);

            Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
            // run waiting txn job, set replica2 to clone
            replica2.setState(Replica.ReplicaState.CLONE);
            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());

            // rerun waiting txn job, set replica2 to normal
            replica2.setState(Replica.ReplicaState.NORMAL);
            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
            Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);

            // run running job
            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

            // finish alter tasks
            List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
            Assertions.assertEquals(3, tasks.size());
            for (AgentTask agentTask : tasks) {
                agentTask.setFinished(true);
            }

            schemaChangeHandler.runAfterCatalogReady();
            Assertions.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
        });
        Assertions.assertTrue(e.getMessage().contains("errCode = 2, detailMessage = Table[testTable1]'s state(SCHEMA_CHANGE) is not NORMAL. Do not allow doing ALTER ops"),
                "unexpected message: " + e.getMessage());
    }

    @Test
    public void testBuildIndexFailedWithMinFailedNum() throws Exception {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(olapTable.getIndexes().size(), 1);
        Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterOps.clear();
        BuildIndexOp buildIndexOp = new BuildIndexOp(tableName, indexName, null, false);
        buildIndexOp.validate(connectContext);
        alterOps.add(buildIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assertions.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assertions.assertEquals(3, tasks.size());

        // if one task failed, the job should be failed
        // if task error is not OBTAIN_LOCK_FAILED, the job should be failed after
        // MIN_FAILED_NUM = 3 times
        AgentTask agentTask = tasks.get(0);
        agentTask.setErrorCode(TStatusCode.IO_ERROR);
        Assertions.assertEquals(agentTask.getFailedTimes(), 0);
        for (int i = 0; i < IndexChangeJob.MIN_FAILED_NUM; i++) {
            agentTask.failed();
            schemaChangeHandler.runAfterCatalogReady();
            if (i < IndexChangeJob.MIN_FAILED_NUM - 1) {
                Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
            }
        }
        Assertions.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangejob.getJobState());
    }

    @Test
    public void testBuildIndexFailedWithMaxFailedNum() throws Exception {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(olapTable.getIndexes().size(), 1);
        Assertions.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterOps.clear();
        BuildIndexOp buildIndexOp = new BuildIndexOp(tableName, indexName, null, false);
        buildIndexOp.validate(connectContext);
        alterOps.add(buildIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assertions.assertEquals(0, indexChangejob.invertedIndexBatchTask.getTaskNum());

        Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assertions.assertEquals(3, indexChangejob.invertedIndexBatchTask.getTaskNum());
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assertions.assertEquals(3, tasks.size());

        // if one task failed, the job should be failed
        // if task error is OBTAIN_LOCK_FAILED, the job should be failed after
        // MAX_FAILED_NUM = 10 times
        AgentTask agentTask = tasks.get(0);
        agentTask.setErrorCode(TStatusCode.OBTAIN_LOCK_FAILED);
        Assertions.assertEquals(agentTask.getFailedTimes(), 0);
        for (int i = 0; i < IndexChangeJob.MAX_FAILED_NUM; i++) {
            agentTask.failed();
            schemaChangeHandler.runAfterCatalogReady();
            if (i < IndexChangeJob.MAX_FAILED_NUM - 1) {
                Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
            }
        }
        Assertions.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangejob.getJobState());
    }

    @Test
    public void testNgramBfBuildIndex() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        Database db = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);
        masterEnv.unprotectCreateDb(db);
        CatalogTestUtil.createDupTable(db);
        OlapTable table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId2);
        String indexName = "ngram_bf_index";
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                "NGRAM_BF",
                Maps.newHashMap(), "ngram bf index");
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                table.getName());
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        alterOps.add(createIndexOp);

        // Test with enable_add_index_for_new_data = true
        ConnectContext context = ConnectContext.get();
        context.getSessionVariable().setEnableAddIndexForNewData(true);
        schemaChangeHandler.process(alterOps, db, table);
        Map<Long, AlterJobV2> indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(1, table.getIndexes().size());
        Assertions.assertEquals("ngram_bf_index", table.getIndexes().get(0).getIndexName());

        SchemaChangeJobV2 jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assertions.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, jobV2.getJobState());

        // Clean up for next test
        table.setIndexes(Lists.newArrayList());
        indexChangeJobMap.clear();
        AgentTaskQueue.clearAllTasks();

        // Test with enable_add_index_for_new_data = false
        context.getSessionVariable().setEnableAddIndexForNewData(false);
        String indexName2 = "ngram_bf_index2";
        IndexDefinition indexDefinition2 = new IndexDefinition(indexName2, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                "NGRAM_BF",
                Maps.newHashMap(), "ngram bf index2");
        createIndexOp = new CreateIndexOp(tableName, indexDefinition2, false);
        createIndexOp.validate(connectContext);
        ArrayList<AlterOp> alterOps2 = new ArrayList<>();
        alterOps2.add(createIndexOp);
        schemaChangeHandler.process(alterOps2, db, table);
        indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.SCHEMA_CHANGE, table.getState());

        jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assertions.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, jobV2.getJobState());
        Assertions.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assertions.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assertions.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER);
        Assertions.assertEquals(1, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, jobV2.getJobState());
        Assertions.assertEquals(1, table.getIndexes().size());
        Assertions.assertEquals("ngram_bf_index2", table.getIndexes().get(0).getIndexName());
    }

    @Test
    public void testCancelNgramBfBuildIndex() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        Database db = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);
        masterEnv.unprotectCreateDb(db);
        CatalogTestUtil.createDupTable(db);
        OlapTable table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId2);
        String indexName = "ngram_bf_index";
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                "NGRAM_BF",
                Maps.newHashMap(), "ngram bf index");
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                table.getName());
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        alterOps.add(createIndexOp);

        //cancel test can only with enable_add_index_for_new_data = false
        ctx.getSessionVariable().setEnableAddIndexForNewData(false);
        schemaChangeHandler.process(alterOps, db, table);
        Map<Long, AlterJobV2> indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assertions.assertEquals(1, indexChangeJobMap.size());
        Assertions.assertEquals(OlapTableState.SCHEMA_CHANGE, table.getState());

        SchemaChangeJobV2 jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assertions.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(AlterJobV2.JobState.WAITING_TXN, jobV2.getJobState());
        Assertions.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assertions.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assertions.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        TableNameInfo tableNameInfo = new TableNameInfo(db.getName(), table.getName());
        CancelAlterTableCommand cancelAlterTableCommand = new CancelAlterTableCommand(
                tableNameInfo,
                CancelAlterTableCommand.AlterType.COLUMN,
                Lists.newArrayList());
        schemaChangeHandler.cancel(cancelAlterTableCommand);

        schemaChangeHandler.runAfterCatalogReady();
        Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, jobV2.getJobState());
    }

    @Test
    public void testDropIndexOnPartitionValidateRejectsStarPartition() throws Exception {
        // PARTITIONS (*) should be rejected: partitionNames is null
        PartitionNamesInfo starPartition = new PartitionNamesInfo(true);
        DropIndexOp dropIndexOp = new DropIndexOp("index1", false, null, true, starPartition);
        try {
            dropIndexOp.validate(new ConnectContext());
            Assertions.fail("Should throw AnalysisException for PARTITIONS (*)");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("PARTITIONS (*) is not supported"));
        }
    }

    @Test
    public void testDropIndexOnPartitionValidateRejectsTempPartition() throws Exception {
        // TEMPORARY PARTITION should be rejected
        PartitionNamesInfo tempPartition = new PartitionNamesInfo(true, Lists.newArrayList("p1"));
        DropIndexOp dropIndexOp = new DropIndexOp("index1", false, null, true, tempPartition);
        try {
            dropIndexOp.validate(new ConnectContext());
            Assertions.fail("Should throw AnalysisException for TEMPORARY PARTITION");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("does not support temporary partitions"));
        }
    }

    @Test
    public void testDropIndexOnPartitionValidateAcceptsNormalPartition() throws Exception {
        // Normal partition spec should pass validate
        PartitionNamesInfo normalPartition = new PartitionNamesInfo(false, Lists.newArrayList("p1", "p2"));
        DropIndexOp dropIndexOp = new DropIndexOp("index1", false, null, true, normalPartition);
        // Should not throw
        dropIndexOp.validate(new ConnectContext());
        Assertions.assertTrue(dropIndexOp.hasPartitionSpec());
        Assertions.assertEquals(2, dropIndexOp.getPartitionNames().size());
    }

    @Test
    public void testDropIndexOnPartitionRejectedInCloudMode() throws Exception {
        PartitionNamesInfo partition = new PartitionNamesInfo(false, Lists.newArrayList("p1"));
        DropIndexOp partitionDrop = new DropIndexOp("index1", false, null, true, partition);
        DropIndexOp tableDrop = new DropIndexOp("index1", false, null, true, null);
        String originalCloudUniqueId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "test_cloud_drop_index_on_partition";
            // Dropping the index from the whole table still works in cloud mode.
            tableDrop.validate(new ConnectContext());
            AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                    () -> partitionDrop.validate(new ConnectContext()));
            Assertions.assertTrue(e.getMessage().contains("DROP INDEX ON PARTITION is not supported in cloud mode"),
                    e.getMessage());
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
        }
    }

    @Test
    public void testDropIndexOnPartitionRejectsNonPartitionedTable() throws UserException {
        // testTable1 uses SinglePartitionInfo (non-partitioned), so DROP INDEX ON PARTITION should fail
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        // First create an inverted index
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableName, indexDefinition, false);
        ConnectContext connectContext = new ConnectContext();
        createIndexOp.validate(connectContext);
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(1, olapTable.getIndexes().size());
        alterOps.clear();

        // Now try DROP INDEX ON PARTITION on this non-partitioned table
        PartitionNamesInfo partitionNamesInfo = new PartitionNamesInfo(false, Lists.newArrayList("p1"));
        DropIndexOp dropIndexOp = new DropIndexOp(indexName, false, tableName, false, partitionNamesInfo);
        dropIndexOp.validate(connectContext);
        alterOps.add(dropIndexOp);
        try {
            schemaChangeHandler.process(alterOps, db, olapTable);
            Assertions.fail("Should throw DdlException for non-partitioned table");
        } catch (DdlException e) {
            Assertions.assertTrue(e.getMessage().contains("is not partitioned"));
        }
        // Index definition should still exist
        Assertions.assertEquals(1, olapTable.getIndexes().size());
    }

    @Test
    public void testDropIndexOnPartitionRejectsNonExistentIndex() throws UserException {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());

        PartitionNamesInfo partitionNamesInfo = new PartitionNamesInfo(false, Lists.newArrayList("p1"));
        DropIndexOp dropIndexOp = new DropIndexOp("non_existent_index", false, tableName, false, partitionNamesInfo);
        dropIndexOp.validate(new ConnectContext());
        alterOps.add(dropIndexOp);
        try {
            schemaChangeHandler.process(alterOps, db, olapTable);
            Assertions.fail("Should throw DdlException for non-existent index");
        } catch (DdlException e) {
            Assertions.assertTrue(e.getMessage().contains("does not exist"));
        }
    }

    @Test
    public void testDropIndexOnPartitionIfExistsNonExistentIndex() throws UserException {
        // IF EXISTS with non-existent index and partition spec should silently succeed
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        TableNameInfo tableName = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());

        PartitionNamesInfo partitionNamesInfo = new PartitionNamesInfo(false, Lists.newArrayList("p1"));
        DropIndexOp dropIndexOp = new DropIndexOp("non_existent_index", true, tableName, false, partitionNamesInfo);
        dropIndexOp.validate(new ConnectContext());
        alterOps.add(dropIndexOp);
        // Should not throw — IF EXISTS silently returns
        schemaChangeHandler.process(alterOps, db, olapTable);
    }

    // Adds an inverted index to the master's table and starts building it, which creates one job.
    private IndexChangeJob createBuildIndexJob(SchemaChangeHandler schemaChangeHandler) throws UserException {
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableNameInfo tableNameInfo = new TableNameInfo(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDefinition indexDefinition = new IndexDefinition(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                "INVERTED",
                Maps.newHashMap(), "balabala");
        CreateIndexOp createIndexOp = new CreateIndexOp(tableNameInfo, indexDefinition, false);
        createIndexOp.validate(new ConnectContext());
        ArrayList<AlterOp> alterOps = new ArrayList<>();
        alterOps.add(createIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        alterOps.clear();
        BuildIndexOp buildIndexOp = new BuildIndexOp(tableNameInfo, indexName, null, false);
        buildIndexOp.validate(new ConnectContext());
        alterOps.add(buildIndexOp);
        schemaChangeHandler.process(alterOps, db, olapTable);
        Assertions.assertEquals(1, schemaChangeHandler.getIndexChangeJobs().size());
        return schemaChangeHandler.getIndexChangeJobs().values().stream().findAny().get();
    }

    // Writes the master's index change jobs with the image module and reads them into the slave,
    // as an FE that starts from a checkpoint image does. An FE that does not know the module skips it
    // but still checks the image checksum, so the module must leave the checksum unchanged.
    private void saveAndLoadIndexChangeJobImage() throws Exception {
        MetaPersistMethod module = PersistMetaModules.MODULES_MAP.get("indexChangeJob");
        Assertions.assertNotNull(module, "no image module saves index change jobs");
        Assertions.assertTrue(PersistMetaModules.MODULES_IN_ORDER.contains(module),
                "the image writer skips the module");
        long checksum = 0x5a5a5a5aL;
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        CountingDataOutputStream out = new CountingDataOutputStream(bytes);
        Assertions.assertEquals(checksum, (long) module.writeMethod.invoke(masterEnv, out, checksum));
        out.flush();
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        Assertions.assertEquals(checksum, (long) module.readMethod.invoke(slaveEnv, in, checksum));
        Assertions.assertEquals(0, in.available());
    }

    @Test
    // a build index job that is unfinished in the image resumes on the FE that loads the image
    public void testUnfinishedBuildIndexJobResumesFromImage() throws Exception {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        IndexChangeJob masterJob = createBuildIndexJob(masterEnv.getSchemaChangeHandler());
        Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, masterJob.getJobState());

        saveAndLoadIndexChangeJobImage();

        FakeEnv.setEnv(slaveEnv);
        SchemaChangeHandler slaveHandler = slaveEnv.getSchemaChangeHandler();
        IndexChangeJob slaveJob = slaveHandler.getIndexChangeJobs().get(masterJob.getJobId());
        Assertions.assertNotNull(slaveJob);
        Assertions.assertEquals(IndexChangeJob.JobState.WAITING_TXN, slaveJob.getJobState());
        Assertions.assertEquals(masterJob.getPartitionId(), slaveJob.getPartitionId());
        Assertions.assertEquals(masterJob.getAlterInvertedIndexesInfo(), slaveJob.getAlterInvertedIndexesInfo());
        Assertions.assertEquals(1, slaveHandler.getAllIndexChangeJobInfos().size());

        // the slave sends the build tasks again and finishes the job
        slaveHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.RUNNING, slaveJob.getJobState());
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assertions.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }
        slaveHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.FINISHED, slaveJob.getJobState());
    }

    @Test
    // finished build index jobs stay listed after an image load, and expired ones are dropped
    public void testFinishedBuildIndexJobKeptInImageUntilExpired() throws Exception {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        fakeEnv = new FakeEnv();
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler masterHandler = masterEnv.getSchemaChangeHandler();
        IndexChangeJob finishedJob = createBuildIndexJob(masterHandler);
        masterHandler.runAfterCatalogReady();
        for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
            agentTask.setFinished(true);
        }
        masterHandler.runAfterCatalogReady();
        Assertions.assertEquals(IndexChangeJob.JobState.FINISHED, finishedJob.getJobState());

        OlapTable olapTable = (OlapTable) masterEnv.getInternalCatalog()
                .getDbOrDdlException(CatalogTestUtil.testDbId1).getTableOrDdlException(CatalogTestUtil.testTableId1);
        IndexChangeJob expiredJob = new IndexChangeJob(masterEnv.getNextId(), CatalogTestUtil.testDbId1,
                olapTable.getId(), olapTable.getName(), 1000L, 0, olapTable.getBaseSchema(), olapTable.getIndexes());
        Assertions.assertTrue(expiredJob.cancelImpl("cancelled for the test"));
        expiredJob.setFinishedTimeMs(System.currentTimeMillis() - (Config.history_job_keep_max_second + 60) * 1000L);
        masterHandler.addIndexChangeJob(expiredJob);
        Assertions.assertEquals(2, masterHandler.getIndexChangeJobs().size());

        saveAndLoadIndexChangeJobImage();

        SchemaChangeHandler slaveHandler = slaveEnv.getSchemaChangeHandler();
        Assertions.assertEquals(1, slaveHandler.getIndexChangeJobs().size());
        IndexChangeJob loadedJob = slaveHandler.getIndexChangeJobs().get(finishedJob.getJobId());
        Assertions.assertEquals(IndexChangeJob.JobState.FINISHED, loadedJob.getJobState());
        Assertions.assertFalse(slaveHandler.runnableIndexChangeJob.containsKey(finishedJob.getJobId()));
        Assertions.assertEquals(finishedJob.getFinishedTimeMs(), loadedJob.getFinishedTimeMs());
        Assertions.assertEquals(1, slaveHandler.getAllIndexChangeJobInfos().size());
    }
}
