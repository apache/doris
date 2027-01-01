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

import org.apache.doris.catalog.Function.BinaryType;
import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.URI;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.CleanUDFCacheTask;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class CatalogRecycleBinTest extends TestWithFeService {
    private static final long CHANGELOG_INDEX_ID = 10001L;
    private static final long CHANGELOG_TABLET_ID = 10002L;

    private Env env;

    @Override
    protected void beforeCreatingConnectContext() throws Exception {
        FeConstants.runningUnitTest = true;
    }

    @Override
    protected void runBeforeEach() throws Exception {
        env = CatalogTestUtil.createTestCatalog();
        Env.getCurrentRecycleBin().clearAll();
    }

    @Test
    public void testRecycleNotEmptyDatabase() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Set<String> tableNames = Sets.newHashSet(CatalogTestUtil.testTable1);
        Set<Long> tableIds = Sets.newHashSet(CatalogTestUtil.testTableId1);

        Assertions.assertThrows(IllegalStateException.class,
                () -> recycleBin.recycleDatabase(db, tableNames, tableIds, false, false, 0),
                "recycle no empty database should fail");
    }

    @Test
    public void testRecycleEmptyDatabase() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database emptyDb1 = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);

        Set<String> emptyTableNames = Sets.newHashSet();
        Set<Long> emptyTableIds = Sets.newHashSet();

        Assertions.assertTrue(recycleBin.recycleDatabase(emptyDb1, emptyTableNames, emptyTableIds, false, false, 0));
        Assertions.assertTrue(recycleBin.isRecycleDatabase(CatalogTestUtil.testDbId1));
    }

    @Test
    public void testRecycleSameNameDatabase() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        // keep the newest one in recycle bin
        Config.max_same_name_catalog_trash_num = 1;

        Database emptyDb1 = new Database(1001, CatalogTestUtil.testDb1);
        Database emptyDb2 = new Database(1002, CatalogTestUtil.testDb1);
        Database emptyDb3 = new Database(1003, CatalogTestUtil.testDb1);

        Set<String> emptyTableNames = Sets.newHashSet();
        Set<Long> emptyTableIds = Sets.newHashSet();

        Assertions.assertTrue(recycleBin.recycleDatabase(emptyDb1, emptyTableNames, emptyTableIds, false, false, 0));
        Assertions.assertTrue(recycleBin.recycleDatabase(emptyDb2, emptyTableNames, emptyTableIds, false, false, 0));
        Assertions.assertTrue(recycleBin.isRecycleDatabase(1001));
        Assertions.assertTrue(recycleBin.isRecycleDatabase(1002));

        // sleep 0.1 second to make sure the recycle time is different
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        Assertions.assertTrue(recycleBin.recycleDatabase(emptyDb3, emptyTableNames, emptyTableIds, false, false, 0));
        Assertions.assertTrue(recycleBin.isRecycleDatabase(1003));

        recycleBin.runAfterCatalogReady();

        // verify that only newest one is left in recycle bin
        Assertions.assertFalse(recycleBin.isRecycleDatabase(1001));
        Assertions.assertFalse(recycleBin.isRecycleDatabase(1002));
        Assertions.assertTrue(recycleBin.isRecycleDatabase(1003));
    }

    @Test
    public void testForceDropDatabase() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database emptyDb = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);

        Set<String> tableNames = Sets.newHashSet();
        Set<Long> tableIds = Sets.newHashSet();

        Assertions.assertTrue(recycleBin.recycleDatabase(emptyDb, tableNames, tableIds, false, true, 0));
        Assertions.assertTrue(recycleBin.isRecycleDatabase(CatalogTestUtil.testDbId1));

        Long recycleTime = recycleBin.getRecycleTimeById(CatalogTestUtil.testDbId1);
        Assertions.assertNotNull(recycleTime);
        Assertions.assertEquals(0L, recycleTime.longValue());

        recycleBin.runAfterCatalogReady();
        // verify that the db has been immediately dropped from recycle bin
        Assertions.assertFalse(recycleBin.isRecycleDatabase(CatalogTestUtil.testDbId1));
        // verify recycle time is no longer present
        Assertions.assertNull(recycleBin.getRecycleTimeById(CatalogTestUtil.testDbId1));
    }

    @Test
    public void testReadRecycleBinDatabaseDoesNotRegisterNereidsFunctions() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();
        String dbName = "recycle_db_with_python_udf";
        String functionName = "recycled_py_udf";
        Database db = new Database(10001, dbName);
        ScalarFunction function = ScalarFunction.createUdf(
                BinaryType.PYTHON_UDF,
                new FunctionName(dbName, functionName),
                new Type[] {Type.INT},
                Type.INT,
                false,
                URI.create("file:///tmp/recycled_py_udf.py"),
                "evaluate",
                null,
                null);
        function.setRuntimeVersion("3.8");
        function.setFunctionCode("def evaluate(x):\n    return x + 1\n");
        function.setNullableMode(NullableMode.ALWAYS_NULLABLE);
        function.setId(10002);
        db.replayAddFunction(function);
        Assertions.assertTrue(hasUdfBuilder(dbName, functionName));

        Assertions.assertTrue(recycleBin.recycleDatabase(db, Sets.newHashSet(), Sets.newHashSet(), false, false, 0));
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        recycleBin.write(new DataOutputStream(outputStream));

        Env.getCurrentEnv().getFunctionRegistry().dropUdfByDb(dbName);
        Assertions.assertFalse(hasUdfBuilder(dbName, functionName));

        CatalogRecycleBin.read(new DataInputStream(new ByteArrayInputStream(outputStream.toByteArray())));
        Assertions.assertFalse(hasUdfBuilder(dbName, functionName));
    }

    private boolean hasUdfBuilder(String dbName, String functionName) {
        Map<String, List<FunctionBuilder>> buildersByName =
                Env.getCurrentEnv().getFunctionRegistry().getName2UdfBuilders().get(dbName);
        return buildersByName != null && buildersByName.containsKey(functionName);
    }

    @Test
    public void testRecycleTable() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        Assertions.assertTrue(recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable, false, false, 0));
        Assertions.assertTrue(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1));

        // test recycling same table again should fail
        Assertions.assertFalse(recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable, false, false, 0));
    }

    @Test
    public void testForceDropTable() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        Assertions.assertTrue(recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable, false, true, 0));

        Long recycleTime = recycleBin.getRecycleTimeById(CatalogTestUtil.testTableId1);
        Assertions.assertNotNull(recycleTime);
        Assertions.assertEquals(0L, recycleTime.longValue());
        Assertions.assertTrue(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1));

        recycleBin.runAfterCatalogReady();
        // verify that the table has been immediately dropped from recycle bin
        Assertions.assertFalse(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1));
        // verify recycle time is no longer present
        Assertions.assertNull(recycleBin.getRecycleTimeById(CatalogTestUtil.testTableId1));
    }

    @Test
    public void testRecyclePartition() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);

        boolean result = recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false
            );
        Assertions.assertTrue(result);
        Assertions.assertTrue(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, CatalogTestUtil.testPartitionId1));

        result = recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false
            );
        // test recycling same partition again should fail
        Assertions.assertFalse(result);
    }

    @Test
    public void testRecycleSameNamePartition() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        // keep the newest one in recycle bin
        Config.max_same_name_catalog_trash_num = 1;

        int recyclePartitionNum = 1;
        do {
            MaterializedIndex index = new MaterializedIndex(1005, IndexState.NORMAL);
            RandomDistributionInfo distributionInfo = new RandomDistributionInfo(1);
            Partition partition = new Partition(recyclePartitionNum, "same name", index, distributionInfo);
            boolean result = recycleBin.recyclePartition(
                    CatalogTestUtil.testDbId1,
                    CatalogTestUtil.testTableId1,
                    CatalogTestUtil.testTable1,
                    partition,
                    null,
                    null,
                    new DataProperty(TStorageMedium.HDD),
                    new ReplicaAllocation((short) 3),
                    false,
                    false
            );
            Assertions.assertTrue(result);
            Assertions.assertTrue(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, recyclePartitionNum));
        } while (recyclePartitionNum++ < 100);

        // sleep 0.1 second to make sure the recycle time is different
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        MaterializedIndex index = new MaterializedIndex(1005, IndexState.NORMAL);
        RandomDistributionInfo distributionInfo = new RandomDistributionInfo(1);
        Partition partition = new Partition(recyclePartitionNum, "same name", index, distributionInfo);
        boolean result = recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false
            );
        Assertions.assertTrue(result);
        Assertions.assertTrue(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, recyclePartitionNum));

        recycleBin.runAfterCatalogReady();

        // verify that only newest one is left in recycle bin
        Set<Long> dbIds = Sets.newHashSet();
        Set<Long> tableIds = Sets.newHashSet();
        Set<Long> partitionIds = Sets.newHashSet();
        recycleBin.getRecycleIds(dbIds, tableIds, partitionIds);

        Assertions.assertEquals(0, dbIds.size());
        Assertions.assertEquals(0, tableIds.size());
        Assertions.assertEquals(1, partitionIds.size());
        Assertions.assertTrue(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, recyclePartitionNum));
    }

    @Test
    public void testRecoverEmptyDatabase() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database emptyDb = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);

        Set<String> tableNames = Sets.newHashSet();
        Set<Long> tableIds = Sets.newHashSet();

        recycleBin.recycleDatabase(emptyDb, tableNames, tableIds, false, false, 0);

        Database recoveredDb = recycleBin.recoverDatabase(CatalogTestUtil.testDb1, -1);
        Assertions.assertNotNull(recoveredDb);
        Assertions.assertEquals(CatalogTestUtil.testDbId1, recoveredDb.getId());
        Assertions.assertFalse(recycleBin.isRecycleDatabase(CatalogTestUtil.testDbId1));
    }

    @Test
    public void testRecoverDatabaseWithTable() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Set<String> tableNames = db.getTableNames();
        Set<Long> tableIds = Sets.newHashSet(db.getTableIds());

        recycleAllTables(db, recycleBin);
        recycleBin.recycleDatabase(db, tableNames, tableIds, false, false, 0);

        // test recovering database with table
        Database recoveredDb = recycleBin.recoverDatabase(CatalogTestUtil.testDb1, -1);
        Assertions.assertNotNull(recoveredDb);
        Assertions.assertEquals(CatalogTestUtil.testDbId1, recoveredDb.getId());
        Assertions.assertFalse(recycleBin.isRecycleDatabase(CatalogTestUtil.testDbId1));
        Assertions.assertTrue(recoveredDb.getTable(CatalogTestUtil.testTableId1).isPresent());
        Assertions.assertFalse(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1));
        Assertions.assertTrue(recoveredDb.getTable(CatalogTestUtil.testTableId2).isPresent());
        Assertions.assertFalse(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId2));

    }

    @Test
    public void testRecoverTable() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable, false, false, 0);
        Assertions.assertTrue(recycleBin.recoverTable(db, CatalogTestUtil.testTable1, -1, null));
        Assertions.assertFalse(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1));
        Assertions.assertNotNull(db.getTable(CatalogTestUtil.testTableId1));
    }

    @Test
    public void testRecoverPartition() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartition1);

        recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false,
                TInvertedIndexFileStorageFormat.SNII,
                "test_storage_policy"
        );

        recycleBin.recoverPartition(CatalogTestUtil.testDbId1, olapTable, CatalogTestUtil.testPartition1, -1, null);
        Assertions.assertFalse(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, CatalogTestUtil.testPartitionId1));
        Assertions.assertNotNull(olapTable.getPartition(CatalogTestUtil.testPartition1));
        Assertions.assertEquals(TInvertedIndexFileStorageFormat.SNII, olapTable.getPartitionInfo()
                .getInvertedIndexFileStorageFormat(CatalogTestUtil.testPartitionId1));
        // storage policy of a recovered partition should be restored from the recycle bin, and the
        // two storage policy representations of the partition should stay consistent
        Assertions.assertEquals("test_storage_policy", olapTable.getPartitionInfo()
                .getStoragePolicy(CatalogTestUtil.testPartitionId1));
        Assertions.assertEquals("test_storage_policy", olapTable.getPartitionInfo()
                .getDataProperty(CatalogTestUtil.testPartitionId1).getStoragePolicy());
    }

    @Test
    public void testRecoverPartitionAfterImageReloadPreservesStoragePolicy() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );
        OlapTable olapTable = (OlapTable) db.getTable(CatalogTestUtil.testTableId1).get();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartition1);

        recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false,
                TInvertedIndexFileStorageFormat.SNII,
                "test_storage_policy"
        );

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        recycleBin.write(new DataOutputStream(outputStream));
        CatalogRecycleBin reloadedBin =
                CatalogRecycleBin.read(new DataInputStream(new ByteArrayInputStream(outputStream.toByteArray())));

        reloadedBin.recoverPartition(CatalogTestUtil.testDbId1, olapTable, CatalogTestUtil.testPartition1, -1, null);
        Assertions.assertEquals("test_storage_policy", olapTable.getPartitionInfo()
                .getStoragePolicy(CatalogTestUtil.testPartitionId1));
        Assertions.assertEquals("test_storage_policy", olapTable.getPartitionInfo()
                .getDataProperty(CatalogTestUtil.testPartitionId1).getStoragePolicy());
    }

    @Test
    public void testRecoverPartitionKeepsStoragePolicyConsistentAfterAlter() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );
        OlapTable olapTable = (OlapTable) db.getTable(CatalogTestUtil.testTableId1).get();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartition1);

        // A per-partition `ALTER ... MODIFY PARTITION (...) SET ("storage_policy" = ...)` updates
        // idToStoragePolicy but leaves DataProperty's storage policy stale, so the two representations
        // diverge. Simulate that: the recycled DataProperty carries the stale (empty) policy, while the
        // authoritative storage policy captured on drop is the altered one.
        DataProperty staleDataProperty = new DataProperty(TStorageMedium.HDD);
        Assertions.assertEquals("", staleDataProperty.getStoragePolicy());

        recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                staleDataProperty,
                new ReplicaAllocation((short) 3),
                false,
                false,
                TInvertedIndexFileStorageFormat.SNII,
                "policy_after_alter"
        );

        recycleBin.recoverPartition(CatalogTestUtil.testDbId1, olapTable, CatalogTestUtil.testPartition1, -1, null);

        // after recover, both storage policy representations must agree on the altered policy
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        Assertions.assertEquals("policy_after_alter",
                partitionInfo.getStoragePolicy(CatalogTestUtil.testPartitionId1));
        Assertions.assertEquals("policy_after_alter",
                partitionInfo.getDataProperty(CatalogTestUtil.testPartitionId1).getStoragePolicy());
    }

    @Test
    public void testRecoverPartitionDoesNotClobberStoragePolicyWhenRecycledPolicyIsEmpty() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );
        OlapTable olapTable = (OlapTable) db.getTable(CatalogTestUtil.testTableId1).get();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartition1);

        DataProperty dataProperty = new DataProperty(TStorageMedium.HDD);
        dataProperty.setStoragePolicy("real_policy");

        recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                dataProperty,
                new ReplicaAllocation((short) 3),
                false,
                false,
                TInvertedIndexFileStorageFormat.SNII,
                ""
        );

        recycleBin.recoverPartition(CatalogTestUtil.testDbId1, olapTable, CatalogTestUtil.testPartition1, -1, null);

        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        Assertions.assertEquals("real_policy",
                partitionInfo.getStoragePolicy(CatalogTestUtil.testPartitionId1));
        Assertions.assertEquals("real_policy",
                partitionInfo.getDataProperty(CatalogTestUtil.testPartitionId1).getStoragePolicy());
    }

    @Test
    public void testGetRecycleIds() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);

        recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable, false, false, 0);

        recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false
        );

        Set<Long> dbIds = Sets.newHashSet();
        Set<Long> tableIdsResult = Sets.newHashSet();
        Set<Long> partitionIds = Sets.newHashSet();

        recycleBin.getRecycleIds(dbIds, tableIdsResult, partitionIds);

        Assertions.assertEquals(0, dbIds.size());
        Assertions.assertTrue(tableIdsResult.contains(CatalogTestUtil.testTableId1));
        Assertions.assertTrue(partitionIds.contains(CatalogTestUtil.testPartitionId1));
    }

    @Test
    public void testAllTabletsInRecycledStatus() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable, false, false, 0);

        // get tablet ids from the table
        List<Long> recycleTabletIds = Lists.newArrayList();
        for (Partition partition : olapTable.getAllPartitions()) {
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.ALL)) {
                for (Tablet tablet : index.getTablets()) {
                    recycleTabletIds.add(tablet.getId());
                }
            }
        }

        List<Long> nonRecycledTabletIds = Lists.newArrayList(999L, 1000L);
        Assertions.assertTrue(recycleBin.allTabletsInRecycledStatus(recycleTabletIds));
        Assertions.assertFalse(recycleBin.allTabletsInRecycledStatus(nonRecycledTabletIds));
    }

    @Test
    public void testEraseDatabaseInstantly() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database emptyDb = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);

        Set<String> tableNames = Sets.newHashSet();
        Set<Long> tableIds = Sets.newHashSet();

        recycleBin.recycleDatabase(emptyDb, tableNames, tableIds, false, false, 0);
        recycleBin.eraseDatabaseInstantly(CatalogTestUtil.testDbId1);
        Assertions.assertFalse(recycleBin.isRecycleDatabase(CatalogTestUtil.testDbId1));
    }

    @Test
    public void testEraseTableInstantly() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable, false, false, 0);
        recycleBin.eraseTableInstantly(CatalogTestUtil.testTableId1);

        // verify table is no longer in recycle bin
        Assertions.assertFalse(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1));
    }

    @Test
    public void testErasePartitionInstantly() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);

        recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false
        );

        recycleBin.erasePartitionInstantly(CatalogTestUtil.testPartitionId1);

        // verify partition is no longer in recycle bin
        Assertions.assertFalse(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, CatalogTestUtil.testPartitionId1));
    }

    @Test
    public void testReplayOperations() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Set<String> tableNames = Sets.newHashSet(db.getTableNames());
        Set<Long> tableIds = Sets.newHashSet(db.getTableIds());

        Optional<Table> table1 = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table1.isPresent());
        Assertions.assertTrue(table1.get() instanceof OlapTable);
        OlapTable olapTable1 = (OlapTable) table1.get();

        Partition partition = olapTable1.getPartition(CatalogTestUtil.testPartitionId1);
        recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false
        );

        recycleAllTables(db, recycleBin);
        recycleBin.recycleDatabase(db, tableNames, tableIds, false, false, 0);

        recycleBin.replayEraseDatabase(CatalogTestUtil.testDbId1);
        recycleBin.replayEraseTable(CatalogTestUtil.testTableId1);
        recycleBin.replayEraseTable(CatalogTestUtil.testTableId2);

        recycleBin.replayErasePartition(CatalogTestUtil.testPartitionId1);

        // verify objects are no longer in recycle bin
        Assertions.assertFalse(recycleBin.isRecycleDatabase(CatalogTestUtil.testDbId1));
        Assertions.assertFalse(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1));
        Assertions.assertFalse(recycleBin.isRecycleTable(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId2));

        Assertions.assertFalse(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, CatalogTestUtil.testPartitionId1));
    }

    @Test
    public void testGetInfo() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Set<String> tableNames = Sets.newHashSet(db.getTableNames());
        Set<Long> tableIds = Sets.newHashSet(db.getTableIds());

        Optional<Table> table1 = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table1.isPresent());
        Assertions.assertTrue(table1.get() instanceof OlapTable);
        OlapTable olapTable1 = (OlapTable) table1.get();

        Partition partition = olapTable1.getPartition(CatalogTestUtil.testPartitionId1);
        recycleBin.recyclePartition(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testTable1,
                partition,
                null,
                null,
                new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 3),
                false,
                false
        );

        recycleAllTables(db, recycleBin);
        recycleBin.recycleDatabase(db, tableNames, tableIds, false, false, 0);

        List<List<String>> info = recycleBin.getInfo();
        Assertions.assertNotNull(info);
        Assertions.assertFalse(info.isEmpty());

        // verify info contains database information
        Set<String> itemTypes = info.stream().map(item -> item.get(0)).collect(Collectors.toSet());
        Assertions.assertTrue(itemTypes.contains("Database"));
        Assertions.assertTrue(itemTypes.contains("Table"));
        Assertions.assertTrue(itemTypes.contains("Partition"));
    }

    @Test
    public void testGetDbToRecycleSize() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Set<String> tableNames = Sets.newHashSet(db.getTableNames());
        Set<Long> tableIds = Sets.newHashSet(db.getTableIds());

        recycleAllTables(db, recycleBin);
        recycleBin.recycleDatabase(db, tableNames, tableIds, false, false, 0);

        Map<Long, Pair<Long, Long>> sizeMap = recycleBin.getDbToRecycleSize();
        Assertions.assertNotNull(sizeMap);
        Assertions.assertTrue(sizeMap.containsKey(CatalogTestUtil.testDbId1));

        Pair<Long, Long> sizes = sizeMap.get(CatalogTestUtil.testDbId1);
        Assertions.assertNotNull(sizes);
        Assertions.assertTrue(sizes.first >= 0);
        Assertions.assertTrue(sizes.second >= 0);
    }

    @Test
    public void testRecoverNonExistentDatabase() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();
        // try to recover a non-existent database
        Assertions.assertThrows(DdlException.class, () -> recycleBin.recoverDatabase("non_existent_db", -1));
    }

    @Test
    public void testRecoverNonExistentTable() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
        );
        // try to recover a non-existent table
        Assertions.assertThrows(DdlException.class,
                () -> recycleBin.recoverTable(db, "non_existent_table", -1, null));
    }

    @Test
    public void testRecoverNonExistentPartition() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        // try to recover a non-existent partition
        Assertions.assertThrows(DdlException.class, () -> recycleBin.recoverPartition(
                CatalogTestUtil.testDbId1, olapTable, "non_existent_partition", -1, null));
    }

    @Test
    public void testAddTabletToInvertedIndex() {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        Database db = CatalogTestUtil.createSimpleDb(
                CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1,
                CatalogTestUtil.testPartitionId1,
                CatalogTestUtil.testIndexId1,
                CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion
            );

        Optional<Table> table = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table.isPresent());
        Assertions.assertTrue(table.get() instanceof OlapTable);

        OlapTable olapTable = (OlapTable) table.get();
        addChangelogIndex(olapTable);
        recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable, false, false, 0);

        TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
        invertedIndex.clear();
        TabletMeta tabletMeta = invertedIndex.getTabletMeta(CatalogTestUtil.testTabletId1);
        Assertions.assertNull(tabletMeta);
        Assertions.assertNull(invertedIndex.getTabletMeta(CHANGELOG_TABLET_ID));

        recycleBin.addTabletToInvertedIndex();

        // verify tablets are added to inverted index
        tabletMeta = invertedIndex.getTabletMeta(CatalogTestUtil.testTabletId1);
        Assertions.assertNotNull(tabletMeta);
        assertChangelogTabletMetaFlags(invertedIndex);
    }

    @Test
    public void testRecreateTabletInvertIndexPreservesChangelogFlag() {
        try (FakeEnv ignored = new FakeEnv()) {
            FakeEnv.setEnv(env);
            Database db = Env.getCurrentInternalCatalog().getDbNullable(CatalogTestUtil.testDbId1);
            Assertions.assertNotNull(db);
            OlapTable olapTable = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            Assertions.assertNotNull(olapTable);
            addChangelogIndex(olapTable);

            TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
            invertedIndex.clear();
            Env.getCurrentInternalCatalog().recreateTabletInvertIndex();

            assertChangelogTabletMetaFlags(invertedIndex);
        }
    }

    @Test
    public void testAddRecycledPartitionTabletPreservesChangelogFlag() {
        try (FakeEnv ignored = new FakeEnv()) {
            FakeEnv.setEnv(env);
            CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();
            Database db = Env.getCurrentInternalCatalog().getDbNullable(CatalogTestUtil.testDbId1);
            Assertions.assertNotNull(db);
            OlapTable olapTable = (OlapTable) db.getTableNullable(CatalogTestUtil.testTableId1);
            Assertions.assertNotNull(olapTable);
            addChangelogIndex(olapTable);
            Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);

            Assertions.assertTrue(recycleBin.recyclePartition(
                    CatalogTestUtil.testDbId1,
                    CatalogTestUtil.testTableId1,
                    CatalogTestUtil.testTable1,
                    partition,
                    null,
                    null,
                    olapTable.getPartitionInfo().getDataProperty(partition.getId()),
                    olapTable.getPartitionInfo().getReplicaAllocation(partition.getId()),
                    false,
                    false));

            TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
            invertedIndex.clear();
            recycleBin.addTabletToInvertedIndex();

            assertChangelogTabletMetaFlags(invertedIndex);
        }
    }

    private void addChangelogIndex(OlapTable olapTable) {
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        Tablet baseTablet = partition.getBaseIndex().getTablet(CatalogTestUtil.testTabletId1);
        LocalTablet changelogTablet = new LocalTablet(CHANGELOG_TABLET_ID);
        baseTablet.setChangelogTabletId(CHANGELOG_TABLET_ID);
        changelogTablet.setChangelogBaseTabletId(baseTablet.getId());

        MaterializedIndex changelogIndex = new MaterializedIndex(CHANGELOG_INDEX_ID, IndexState.NORMAL);
        changelogIndex.setIsChangelog(true);
        changelogIndex.addTablet(changelogTablet, null, true);
        partition.createRollupIndex(changelogIndex);

        MaterializedIndexMeta baseIndexMeta = olapTable.getBaseIndexMeta();
        MaterializedIndexMeta changelogIndexMeta = new MaterializedIndexMeta(
                CHANGELOG_INDEX_ID,
                baseIndexMeta.getSchema(),
                baseIndexMeta.getSchemaVersion(),
                baseIndexMeta.getSchemaHash(),
                baseIndexMeta.getShortKeyColumnCount(),
                baseIndexMeta.getStorageType(),
                baseIndexMeta.getKeysType(),
                null);
        olapTable.setChangelogIndexMeta(changelogIndexMeta, "test_changelog_index");
    }

    private void assertChangelogTabletMetaFlags(TabletInvertedIndex invertedIndex) {
        TabletMeta baseTabletMeta = invertedIndex.getTabletMeta(CatalogTestUtil.testTabletId1);
        TabletMeta changelogTabletMeta = invertedIndex.getTabletMeta(CHANGELOG_TABLET_ID);
        Assertions.assertNotNull(baseTabletMeta);
        Assertions.assertNotNull(changelogTabletMeta);
        Assertions.assertFalse(baseTabletMeta.isChangelog());
        Assertions.assertTrue(changelogTabletMeta.isChangelog());
    }

    public void recycleAllTables(Database db, CatalogRecycleBin recycleBin) {
        Optional<Table> table1 = db.getTable(CatalogTestUtil.testTableId1);
        Assertions.assertTrue(table1.isPresent());
        Assertions.assertTrue(table1.get() instanceof OlapTable);
        OlapTable olapTable1 = (OlapTable) table1.get();

        Optional<Table> table2 = db.getTable(CatalogTestUtil.testTableId2);
        Assertions.assertTrue(table2.isPresent());
        Assertions.assertTrue(table2.get() instanceof OlapTable);
        OlapTable olapTable2 = (OlapTable) table2.get();

        db.unregisterTable(CatalogTestUtil.testTableId1);
        recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable1, false, false, 0);

        db.unregisterTable(CatalogTestUtil.testTableId2);
        recycleBin.recycleTable(CatalogTestUtil.testDbId1, olapTable2, false, false, 0);
    }

    @Test
    public void testConcurrentReadsDoNotBlock() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        // Recycle several partitions
        for (int i = 1; i <= 50; i++) {
            MaterializedIndex index = new MaterializedIndex(2000 + i, IndexState.NORMAL);
            RandomDistributionInfo dist = new RandomDistributionInfo(1);
            Partition partition = new Partition(3000 + i, "part_" + i, index, dist);
            recycleBin.recyclePartition(
                    CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1,
                    CatalogTestUtil.testTable1, partition, null, null,
                    new DataProperty(TStorageMedium.HDD), new ReplicaAllocation((short) 3),
                    false, false);
        }

        // Multiple reader threads should run concurrently without blocking each other
        int numReaders = 10;
        CyclicBarrier barrier = new CyclicBarrier(numReaders);
        ExecutorService executor = Executors.newFixedThreadPool(numReaders);
        List<Future<Boolean>> futures = new ArrayList<>();

        for (int i = 0; i < numReaders; i++) {
            futures.add(executor.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                // Perform various read operations concurrently
                for (int j = 1; j <= 50; j++) {
                    recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1,
                            CatalogTestUtil.testTableId1, 3000 + j);
                    recycleBin.getRecycleTimeById(3000 + j);
                }
                Set<Long> dbIds = Sets.newHashSet();
                Set<Long> tableIds = Sets.newHashSet();
                Set<Long> partIds = Sets.newHashSet();
                recycleBin.getRecycleIds(dbIds, tableIds, partIds);
                return true;
            }));
        }

        executor.shutdown();
        Assertions.assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        for (Future<Boolean> f : futures) {
            Assertions.assertTrue(f.get());
        }
    }

    @Test
    public void testConcurrentRecycleAndRead() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        AtomicBoolean readerError = new AtomicBoolean(false);
        AtomicBoolean writerDone = new AtomicBoolean(false);
        CountDownLatch startLatch = new CountDownLatch(1);

        // Writer thread: continuously recycles partitions
        Thread writer = new Thread(() -> {
            try {
                startLatch.await();
                for (int i = 1; i <= 100; i++) {
                    MaterializedIndex index = new MaterializedIndex(4000 + i, IndexState.NORMAL);
                    RandomDistributionInfo dist = new RandomDistributionInfo(1);
                    Partition partition = new Partition(5000 + i, "cpart_" + i, index, dist);
                    recycleBin.recyclePartition(
                            CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1,
                            CatalogTestUtil.testTable1, partition, null, null,
                            new DataProperty(TStorageMedium.HDD), new ReplicaAllocation((short) 3),
                            false, false);
                }
            } catch (Exception e) {
                readerError.set(true);
            } finally {
                writerDone.set(true);
            }
        });

        // Reader threads: continuously read while writer is active
        List<Thread> readers = new ArrayList<>();
        for (int r = 0; r < 5; r++) {
            Thread reader = new Thread(() -> {
                try {
                    startLatch.await();
                    while (!writerDone.get()) {
                        // These should never throw ConcurrentModificationException
                        Set<Long> dbIds = Sets.newHashSet();
                        Set<Long> tableIds = Sets.newHashSet();
                        Set<Long> partIds = Sets.newHashSet();
                        recycleBin.getRecycleIds(dbIds, tableIds, partIds);
                        recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1,
                                CatalogTestUtil.testTableId1, 5001);
                    }
                } catch (Exception e) {
                    readerError.set(true);
                }
            });
            readers.add(reader);
        }

        writer.start();
        readers.forEach(Thread::start);
        startLatch.countDown();

        writer.join(30_000);
        for (Thread reader : readers) {
            reader.join(30_000);
        }

        Assertions.assertFalse(readerError.get(), "Reader or writer thread encountered an error");
        // Verify all 100 partitions were recycled
        for (int i = 1; i <= 100; i++) {
            Assertions.assertTrue(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1,
                    CatalogTestUtil.testTableId1, 5000 + i));
        }
    }

    @Test
    public void testMicrobatchEraseReleasesLockBetweenItems() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();

        // Recycle many partitions
        int numPartitions = 50;
        for (int i = 1; i <= numPartitions; i++) {
            MaterializedIndex index = new MaterializedIndex(6000 + i, IndexState.NORMAL);
            RandomDistributionInfo dist = new RandomDistributionInfo(1);
            Partition partition = new Partition(7000 + i, "epart_" + i, index, dist);
            recycleBin.recyclePartition(
                    CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1,
                    CatalogTestUtil.testTable1, partition, null, null,
                    new DataProperty(TStorageMedium.HDD), new ReplicaAllocation((short) 3),
                    false, false);
        }

        // Verify all were recycled
        Set<Long> dbIds = Sets.newHashSet();
        Set<Long> tableIds = Sets.newHashSet();
        Set<Long> partitionIds = Sets.newHashSet();
        recycleBin.getRecycleIds(dbIds, tableIds, partitionIds);
        Assertions.assertEquals(numPartitions, partitionIds.size());

        // Now run erase daemon which should process items one at a time
        // While erase is running, a concurrent recyclePartition should be able to
        // proceed between items (not blocked for the entire erase duration)
        AtomicBoolean recycleCompleted = new AtomicBoolean(false);
        AtomicBoolean eraseStarted = new AtomicBoolean(false);

        Thread eraseThread = new Thread(() -> {
            eraseStarted.set(true);
            recycleBin.runAfterCatalogReady();
        });

        eraseThread.start();

        // Wait briefly for erase to start, then try to recycle a new partition
        Thread.sleep(50);
        if (eraseStarted.get()) {
            MaterializedIndex newIndex = new MaterializedIndex(8000, IndexState.NORMAL);
            RandomDistributionInfo newDist = new RandomDistributionInfo(1);
            Partition newPartition = new Partition(9000, "new_part", newIndex, newDist);
            recycleBin.recyclePartition(
                    CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1,
                    CatalogTestUtil.testTable1, newPartition, null, null,
                    new DataProperty(TStorageMedium.HDD), new ReplicaAllocation((short) 3),
                    false, false);
            recycleCompleted.set(true);
        }

        eraseThread.join(60_000);
        Assertions.assertFalse(eraseThread.isAlive(), "Erase thread should have finished");

        // The new partition should have been recycled successfully
        if (eraseStarted.get()) {
            Assertions.assertTrue(recycleCompleted.get(), "recyclePartition should succeed during erase");
            Assertions.assertTrue(recycleBin.isRecyclePartition(CatalogTestUtil.testDbId1,
                    CatalogTestUtil.testTableId1, 9000));
        }
    }

    @Test
    public void testEraseDatabaseSubmitsCleanUdfCacheTasks() throws Exception {
        CatalogRecycleBin recycleBin = Env.getCurrentRecycleBin();
        int backendCount = Env.getCurrentSystemInfo().getAllBackendsByAllCluster().size();
        Assertions.assertTrue(backendCount > 0);

        Database instantDb = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);
        ScalarFunction instantFn = new ScalarFunction(
                new FunctionName(CatalogTestUtil.testDb1, "py_resident_instant"),
                Lists.newArrayList(Type.INT), Type.INT, false, "evaluate",
                BinaryType.PYTHON_UDF, true, true, NullableMode.ALWAYS_NULLABLE);
        instantFn.setAutoSuspend(-1L);
        instantDb.addFunction(instantFn, false);
        Assertions.assertTrue(instantFn.getId() > 0);

        long expiredDbId = CatalogTestUtil.testDbId1 + 100;
        String expiredDbName = "test_py_udf_expired_db";
        Database expiredDb = new Database(expiredDbId, expiredDbName);
        ScalarFunction expiredFn = new ScalarFunction(
                new FunctionName(expiredDbName, "py_resident_expired"),
                Lists.newArrayList(Type.INT), Type.INT, false, "evaluate",
                BinaryType.PYTHON_UDF, true, true, NullableMode.ALWAYS_NULLABLE);
        expiredFn.setAutoSuspend(-1L);
        expiredDb.addFunction(expiredFn, false);
        Assertions.assertTrue(expiredFn.getId() > 0);

        try (MockedStatic<AgentTaskExecutor> mockedExecutor = Mockito.mockStatic(AgentTaskExecutor.class)) {
            recycleBin.recycleDatabase(instantDb, Sets.newHashSet(), Sets.newHashSet(), false, false, 0);
            mockedExecutor.verifyNoInteractions();

            recycleBin.eraseDatabaseInstantly(instantDb.getId());
            ArgumentCaptor<AgentBatchTask> instantCaptor = ArgumentCaptor.forClass(AgentBatchTask.class);
            mockedExecutor.verify(() -> AgentTaskExecutor.submit(instantCaptor.capture()), Mockito.times(1));
            List<AgentTask> instantTasks = instantCaptor.getValue().getAllTasks();
            Assertions.assertEquals(backendCount, instantTasks.size());
            for (AgentTask task : instantTasks) {
                Assertions.assertTrue(task instanceof CleanUDFCacheTask);
                CleanUDFCacheTask cleanTask = (CleanUDFCacheTask) task;
                Assertions.assertEquals(instantFn.getId(), cleanTask.toThrift().getFunctionId());
                Assertions.assertEquals(instantFn.signatureString(), cleanTask.toThrift().getFunctionSignature());
            }

            mockedExecutor.clearInvocations();
            recycleBin.recycleDatabase(expiredDb, Sets.newHashSet(), Sets.newHashSet(), false, true, 0);
            mockedExecutor.verifyNoInteractions();

            recycleBin.runAfterCatalogReady();
            ArgumentCaptor<AgentBatchTask> expiredCaptor = ArgumentCaptor.forClass(AgentBatchTask.class);
            mockedExecutor.verify(() -> AgentTaskExecutor.submit(expiredCaptor.capture()), Mockito.times(1));
            List<AgentTask> expiredTasks = expiredCaptor.getValue().getAllTasks();
            Assertions.assertEquals(backendCount, expiredTasks.size());
            for (AgentTask task : expiredTasks) {
                Assertions.assertTrue(task instanceof CleanUDFCacheTask);
                CleanUDFCacheTask cleanTask = (CleanUDFCacheTask) task;
                Assertions.assertEquals(expiredFn.getId(), cleanTask.toThrift().getFunctionId());
                Assertions.assertEquals(expiredFn.signatureString(), cleanTask.toThrift().getFunctionSignature());
            }
        }
    }
}
