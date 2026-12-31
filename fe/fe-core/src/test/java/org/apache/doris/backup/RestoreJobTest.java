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

package org.apache.doris.backup;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.backup.BackupJobInfo.BackupIndexInfo;
import org.apache.doris.backup.BackupJobInfo.BackupOlapTableInfo;
import org.apache.doris.backup.BackupJobInfo.BackupPartitionInfo;
import org.apache.doris.backup.BackupJobInfo.BackupTabletInfo;
import org.apache.doris.catalog.AggStateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionInfo;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.MarkedCountDownLatch;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TStorageMedium;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.Adler32;

public class RestoreJobTest {

    private Database db;
    private BackupJobInfo jobInfo;
    private RestoreJob job;
    private String label = "test_label";

    private AtomicLong id = new AtomicLong(50000);

    private OlapTable expectedRestoreTbl;

    private long repoId = 20000;

    private Env env = Mockito.mock(Env.class);
    private InternalCatalog catalog = Mockito.mock(InternalCatalog.class);

    private MockBackupHandler backupHandler;

    private MockRepositoryMgr repoMgr;

    public RestoreJobTest() throws UserException {
    }

    // Thread is not mockable in Jmockit, use subclass instead
    private final class MockBackupHandler extends BackupHandler {
        public MockBackupHandler(Env env) {
            super(env);
        }

        @Override
        public RepositoryMgr getRepoMgr() {
            return repoMgr;
        }
    }

    // Thread is not mockable in Jmockit, use subclass instead
    private final class MockRepositoryMgr extends RepositoryMgr {
        public MockRepositoryMgr() {
            super();
        }

        @Override
        public Repository getRepo(long repoId) {
            return repo;
        }
    }

    private EditLog editLog = Mockito.mock(EditLog.class);
    private SystemInfoService systemInfoService = Mockito.mock(SystemInfoService.class);

    private Repository repo = Mockito.spy(new Repository(repoId, "repo", false, "bos://my_repo",
            StorageAdapter.ofBroker("broker", Maps.newHashMap())));

    private BackupMeta backupMeta;

    private MockedStatic<Env> mockedEnvStatic;
    @SuppressWarnings("rawtypes")
    private MockedConstruction<MarkedCountDownLatch> mockedMarkedCountDownLatch;

    @BeforeEach
    public void setUp() throws Exception {
        db = CatalogMocker.mockDb();
        backupHandler = new MockBackupHandler(env);
        repoMgr = new MockRepositoryMgr();

        Deencapsulation.setField(env, "backupHandler", backupHandler);

        mockedEnvStatic = Mockito.mockStatic(Env.class);
        mockedEnvStatic.when(Env::getCurrentEnvJournalVersion).thenReturn(FeConstants.meta_version);
        mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(systemInfoService);

        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(db);
        Mockito.when(env.getNextId()).thenAnswer(inv -> id.getAndIncrement());
        Mockito.when(env.getEditLog()).thenReturn(editLog);

        Mockito.doAnswer(inv -> {
            List<Long> beIds = Lists.newArrayList();
            beIds.add(CatalogMocker.BACKEND1_ID);
            beIds.add(CatalogMocker.BACKEND2_ID);
            beIds.add(CatalogMocker.BACKEND3_ID);
            return beIds;
        }).when(systemInfoService).selectBackendIdsForReplicaCreation(
                Mockito.any(ReplicaAllocation.class),
                Mockito.anyMap(),
                Mockito.any(TStorageMedium.class),
                Mockito.eq(false),
                Mockito.eq(true));

        Mockito.doAnswer(inv -> {
            BackupJob job = inv.getArgument(0);
            System.out.println("log backup job: " + job);
            return null;
        }).when(editLog).logBackupJob(Mockito.any(BackupJob.class));

        Mockito.doReturn(Status.OK).when(repo).upload(Mockito.anyString(), Mockito.anyString());
        Mockito.doAnswer(inv -> {
            List<BackupMeta> metas = inv.getArgument(1);
            metas.add(backupMeta);
            return Status.OK;
        }).when(repo).getSnapshotMetaFile(Mockito.eq(label), Mockito.anyList(), Mockito.eq(-1));

        mockedMarkedCountDownLatch = Mockito.mockConstruction(MarkedCountDownLatch.class,
                Mockito.withSettings().defaultAnswer(Mockito.CALLS_REAL_METHODS),
                (mock, context) -> {
                    Mockito.doReturn(true).when(mock).await(Mockito.anyLong(), Mockito.any(TimeUnit.class));
                });

        // gen BackupJobInfo
        jobInfo = new BackupJobInfo();
        jobInfo.backupTime = System.currentTimeMillis();
        jobInfo.dbId = CatalogMocker.TEST_DB_ID;
        jobInfo.dbName = CatalogMocker.TEST_DB_NAME;
        jobInfo.name = label;
        jobInfo.success = true;

        expectedRestoreTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_ID);
        BackupOlapTableInfo tblInfo = new BackupOlapTableInfo();
        tblInfo.id = CatalogMocker.TEST_TBL2_ID;
        jobInfo.backupOlapTableObjects.put(CatalogMocker.TEST_TBL2_NAME, tblInfo);

        for (Partition partition : expectedRestoreTbl.getPartitions()) {
            BackupPartitionInfo partInfo = new BackupPartitionInfo();
            partInfo.id = partition.getId();
            tblInfo.partitions.put(partition.getName(), partInfo);

            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE)) {
                BackupIndexInfo idxInfo = new BackupIndexInfo();
                idxInfo.id = index.getId();
                idxInfo.schemaHash = expectedRestoreTbl.getSchemaHashByIndexId(index.getId());
                partInfo.indexes.put(expectedRestoreTbl.getIndexNameById(index.getId()), idxInfo);

                for (Tablet tablet : index.getTablets()) {
                    List<String> files = Lists.newArrayList(tablet.getId() + ".dat",
                            tablet.getId() + ".idx", tablet.getId() + ".hdr");
                    BackupTabletInfo tabletInfo = new BackupTabletInfo(tablet.getId(), files);
                    idxInfo.sortedTabletInfoList.add(tabletInfo);
                }
            }
        }

        // drop this table, cause we want to try restoring this table
        db.unregisterTable(expectedRestoreTbl.getName());

        job = new RestoreJob(label, "2018-01-01 01:01:01", db.getId(), db.getFullName(), jobInfo, false,
                new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false, false, false, false,
                env, repo.getId());

        List<Table> tbls = Lists.newArrayList();
        List<Resource> resources = Lists.newArrayList();
        tbls.add(expectedRestoreTbl);
        backupMeta = new BackupMeta(tbls, resources);
    }

    @AfterEach
    public void tearDown() {
        if (mockedEnvStatic != null) {
            mockedEnvStatic.close();
        }
        if (mockedMarkedCountDownLatch != null) {
            mockedMarkedCountDownLatch.close();
        }
    }

    @Test
    public void testRestoreAggStateSignatures() {
        mockedEnvStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(env.getFunctionRegistry()).thenReturn(new FunctionRegistry());
        OlapTable legacy = tableWithStateInRollup(10L, null);
        OlapTable narrow = tableWithStateInRollup(20L, ScalarType.createDecimalV3Type(38, 2));
        OlapTable wide = tableWithStateInRollup(30L, ScalarType.createDecimalV3Type(76, 2));
        Assertions.assertEquals(RestoreJob.aggStateSignatures(legacy), RestoreJob.aggStateSignatures(narrow));
        Assertions.assertNotEquals(RestoreJob.aggStateSignatures(legacy), RestoreJob.aggStateSignatures(wide));
        Assertions.assertNotEquals(RestoreJob.aggStateSignatures(narrow), RestoreJob.aggStateSignatures(wide));
    }

    private OlapTable tableWithStateInRollup(long rollupId, Type resultType) {
        AggStateType state = new AggStateType("sum", true, Lists.newArrayList(ScalarType.createDecimalV3Type(18, 2)),
                Lists.newArrayList(false), resultType);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getIndexNameToId()).thenReturn(Map.of("base", 1L, "rollup", rollupId));
        Mockito.when(table.getSchemaByIndexId(1L, true)).thenReturn(Lists.newArrayList(new Column("k", Type.INT)));
        Mockito.when(table.getSchemaByIndexId(rollupId, true)).thenReturn(Lists.newArrayList(new Column("s", state)));
        return table;
    }

    @Test
    public void testSignature() throws AnalysisException {
        Adler32 sig1 = new Adler32();
        sig1.update("name1".getBytes());
        sig1.update("name2".getBytes());
        System.out.println("sig1: " + Math.abs((int) sig1.getValue()));

        Adler32 sig2 = new Adler32();
        sig2.update("name2".getBytes());
        sig2.update("name1".getBytes());
        System.out.println("sig2: " + Math.abs((int) sig2.getValue()));

        OlapTable tbl = db.getOlapTableOrAnalysisException(CatalogMocker.TEST_TBL_NAME);
        List<String> partNames = Lists.newArrayList(tbl.getPartitionNames());
        System.out.println(partNames);
        System.out.println("tbl signature: " + tbl.getSignature(BackupHandler.SIGNATURE_VERSION, partNames));
        tbl.setName("newName");
        partNames = Lists.newArrayList(tbl.getPartitionNames());
        System.out.println("tbl signature: " + tbl.getSignature(BackupHandler.SIGNATURE_VERSION, partNames));
    }

    @Test
    public void testSerialization() throws IOException, AnalysisException {
        // 1. Write objects to file
        final Path path = Files.createTempFile("restoreJob", "tmp");
        DataOutputStream out = new DataOutputStream(Files.newOutputStream(path));

        job.write(out);
        out.flush();
        out.close();

        // 2. Read objects from file
        DataInputStream in = new DataInputStream(Files.newInputStream(path));

        RestoreJob job2 = RestoreJob.read(in);

        Assertions.assertEquals(job.getJobId(), job2.getJobId());
        Assertions.assertEquals(job.getDbId(), job2.getDbId());
        Assertions.assertEquals(job.getCreateTime(), job2.getCreateTime());
        Assertions.assertEquals(job.getType(), job2.getType());

        // 3. delete files
        in.close();
        Files.delete(path);
    }

    @Test
    public void testResetPartitionVisibleAndNextVersionForRestore() throws Exception {
        long visibleVersion = 1234;
        long remotePartId = 123;
        String partName = "p20240723";
        MaterializedIndex index = new MaterializedIndex();
        Partition remotePart = new Partition(remotePartId, partName, index, new HashDistributionInfo());
        remotePart.setVisibleVersionAndTime(visibleVersion, 0);
        remotePart.setNextVersion(visibleVersion + 10);

        OlapTable localTbl = new OlapTable();
        localTbl.setPartitionInfo(new PartitionInfo(PartitionType.RANGE));
        OlapTable remoteTbl = new OlapTable();
        remoteTbl.addPartition(remotePart);
        remoteTbl.setPartitionInfo(new PartitionInfo(PartitionType.RANGE));

        ReplicaAllocation alloc = new ReplicaAllocation();
        job.resetPartitionForRestore(localTbl, remoteTbl, partName, alloc);

        Partition localPart = remoteTbl.getPartition(partName);
        Assertions.assertEquals(localPart.getVisibleVersion(), visibleVersion);
        Assertions.assertEquals(localPart.getNextVersion(), visibleVersion + 1);
    }

    @Test
    public void testRestoreLegacyRangePartitionToShortName() throws Exception {
        OlapTable backup = autoRangeTable(100, true);
        OlapTable target = autoRangeTable(200, true);
        addRangePartition(backup, 101, "p20261218000000", "2026-12-18", "2026-12-19");
        Partition shortPartition = addRangePartition(target, 201, "p20261218", "2026-12-18", "2026-12-19");
        addRangePartition(target, 202, "p20261219", "2026-12-19", "2026-12-20");
        BackupOlapTableInfo backupInfo = new BackupOlapTableInfo();
        BackupPartitionInfo backupPartitionInfo = new BackupPartitionInfo();
        backupPartitionInfo.id = 101;
        backupInfo.partitions.put("p20261218000000", backupPartitionInfo);
        Map.Entry<String, BackupPartitionInfo> entry = backupInfo.partitions.entrySet().iterator().next();

        job.markExistingPartitionsForRestore(target, backup, backupInfo);
        Assertions.assertSame(shortPartition, job.getRestoreTargetPartition(target, entry));
        Assertions.assertEquals(Partition.PartitionState.RESTORE, shortPartition.getState());
        Assertions.assertEquals("p20261218", shortPartition.getName());

        jobInfo.backupOlapTableObjects.clear();
        jobInfo.backupOlapTableObjects.put(target.getName(), backupInfo);
        db.registerTable(target);
        RestoreJob replayed = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job), RestoreJob.class);
        replayed.setEnv(env);
        Assertions.assertSame(shortPartition, replayed.getRestoreTargetPartition(target, entry));
        replayed.setTableStateToNormalAndUpdateProperties(db, false, true);
        Assertions.assertEquals(Partition.PartitionState.NORMAL, shortPartition.getState());

        Deencapsulation.setField(replayed, "isCleanPartitions", true);
        Deencapsulation.invoke(replayed, "dropNonRestoredPartitions", db, target, backupInfo);
        Mockito.verify(catalog).dropPartitionWithoutCheck(db, target, "p20261219", false, false);
        Mockito.verify(catalog, Mockito.never())
                .dropPartitionWithoutCheck(db, target, "p20261218", false, false);
    }

    @Test
    public void testRestoreLegacyRangePartitionPreservesNameAndRangeChecks() throws Exception {
        OlapTable backup = autoRangeTable(100, true);
        addRangePartition(backup, 101, "p20261218000000", "2026-12-18", "2026-12-19");
        BackupOlapTableInfo backupInfo = new BackupOlapTableInfo();
        BackupPartitionInfo backupPartitionInfo = new BackupPartitionInfo();
        backupPartitionInfo.id = 101;
        backupInfo.partitions.put("p20261218000000", backupPartitionInfo);
        Map.Entry<String, BackupPartitionInfo> entry = backupInfo.partitions.entrySet().iterator().next();

        OlapTable target = autoRangeTable(200, true);
        Partition overlapping = addRangePartition(target, 201, "p20261218", "2026-12-18", "2026-12-20");
        job.markExistingPartitionsForRestore(target, backup, backupInfo);
        Assertions.assertNull(job.getRestoreTargetPartition(target, entry));
        Assertions.assertEquals(Partition.PartitionState.NORMAL, overlapping.getState());

        OlapTable manualTarget = autoRangeTable(300, false);
        addRangePartition(manualTarget, 301, "p20261218", "2026-12-18", "2026-12-19");
        job.markExistingPartitionsForRestore(manualTarget, backup, backupInfo);
        Assertions.assertNull(job.getRestoreTargetPartition(manualTarget, entry));

        OlapTable withSameName = autoRangeTable(400, true);
        Partition sameName = addRangePartition(withSameName, 401, "p20261218000000", "2026-12-17", "2026-12-18");
        Partition shortName = addRangePartition(withSameName, 402, "p20261218", "2026-12-18", "2026-12-19");
        job.markExistingPartitionsForRestore(withSameName, backup, backupInfo);
        Assertions.assertSame(sameName, job.getRestoreTargetPartition(withSameName, entry));
        Assertions.assertEquals(Partition.PartitionState.NORMAL, shortName.getState());
    }

    private OlapTable autoRangeTable(long id, boolean automatic) {
        List<Column> columns = List.of(new Column("event_day", Type.DATEV2));
        Expr dateTrunc = new FunctionCallExpr("date_trunc",
                List.of(new SlotRef(new TableNameInfo("events"), "event_day"), new StringLiteral("day")), true);
        RangePartitionInfo partitionInfo = new RangePartitionInfo(automatic,
                new ArrayList<>(List.of(dateTrunc)), columns);
        return new OlapTable(id, "restore_short_name", columns, KeysType.DUP_KEYS, partitionInfo,
                new HashDistributionInfo(1, columns));
    }

    private Partition addRangePartition(OlapTable table, long id, String name, String start, String end)
            throws AnalysisException {
        List<Column> columns = table.getPartitionInfo().getPartitionColumns();
        PartitionKey lower = PartitionKey.createPartitionKey(List.of(new PartitionValue(start)), columns);
        PartitionKey upper = PartitionKey.createPartitionKey(List.of(new PartitionValue(end)), columns);
        Partition partition = new Partition(id, name, new MaterializedIndex(), new HashDistributionInfo());
        table.addPartition(partition);
        table.getPartitionInfo().setItem(id, false, new RangePartitionItem(Range.closedOpen(lower, upper)));
        return partition;
    }

    @Test
    public void testNonAtomicForceReplaceNormalizedOnReplay() throws Exception {
        RestoreJob nonAtomicJob = new RestoreJob(label, "2018-01-01 01:01:01", db.getId(), db.getFullName(),
                jobInfo, false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false,
                false, false, false /* isAtomicRestore */, true /* isForceReplace */, env, 20000L);
        Assertions.assertFalse(nonAtomicJob.isForceReplace);

        Path path = Files.createTempFile("restoreJobForceReplace", "tmp");
        try {
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(path))) {
                nonAtomicJob.write(out);
            }
            try (DataInputStream in = new DataInputStream(Files.newInputStream(path))) {
                RestoreJob replayed = RestoreJob.read(in);
                Assertions.assertFalse(replayed.isAtomicRestore);
                Assertions.assertFalse(replayed.isForceReplace);
            }

            // Legacy job persisted before normalization with raw force_replace=true and atomic_restore=false.
            nonAtomicJob.properties.put("force_replace", "true");
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(path))) {
                nonAtomicJob.write(out);
            }
            try (DataInputStream in = new DataInputStream(Files.newInputStream(path))) {
                RestoreJob replayedLegacy = RestoreJob.read(in);
                Assertions.assertFalse(replayedLegacy.isAtomicRestore);
                Assertions.assertFalse(replayedLegacy.isForceReplace);
            }
        } finally {
            Files.deleteIfExists(path);
        }
    }
}
