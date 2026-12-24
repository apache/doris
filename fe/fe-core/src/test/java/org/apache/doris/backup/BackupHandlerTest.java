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

import org.apache.doris.analysis.StorageBackend;
import org.apache.doris.catalog.BrokerMgr;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.LocalTabletInvertedIndex;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.info.TableNameInfo;
import org.apache.doris.info.TableRefInfo;
import org.apache.doris.nereids.trees.plans.commands.BackupCommand;
import org.apache.doris.nereids.trees.plans.commands.CancelBackupCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateRepositoryCommand;
import org.apache.doris.nereids.trees.plans.commands.RestoreCommand;
import org.apache.doris.nereids.trees.plans.commands.info.LabelNameInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.task.DirMoveTask;
import org.apache.doris.task.DownloadTask;
import org.apache.doris.task.SnapshotTask;
import org.apache.doris.task.UploadTask;
import org.apache.doris.thrift.TFinishTaskRequest;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.nio.file.FileVisitOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class BackupHandlerTest {

    private BackupHandler handler;

    @Mocked
    private Env env;
    @Mocked
    private InternalCatalog catalog;
    @Mocked
    private BrokerMgr brokerMgr;
    @Mocked
    private EditLog editLog;

    private Database db;
    private final Map<String, Database> submissionDbs = new ConcurrentHashMap<>();

    private long idGen = 0;

    private File rootDir;

    private String tmpPath = "./tmp" + System.currentTimeMillis();

    private TabletInvertedIndex invertedIndex = new LocalTabletInvertedIndex();

    @Before
    public void setUp() throws Exception {
        Config.tmp_dir = tmpPath;
        rootDir = new File(Config.tmp_dir);
        rootDir.mkdirs();
        FeConstants.runningUnitTest = true;

        new Expectations() {
            {
                env.getBrokerMgr();
                minTimes = 0;
                result = brokerMgr;

                env.getNextId();
                minTimes = 0;
                result = idGen++;

                env.getEditLog();
                minTimes = 0;
                result = editLog;

                Env.getCurrentEnv();
                minTimes = 0;
                result = env;

                Env.getCurrentEnvJournalVersion();
                minTimes = 0;
                result = FeConstants.meta_version;

                Env.getCurrentInvertedIndex();
                minTimes = 0;
                result = invertedIndex;
            }
        };

        db = CatalogMocker.mockDb();
        catalog = Deencapsulation.newInstance(InternalCatalog.class);

        new Expectations() {
            {
                env.getInternalCatalog();
                minTimes = 0;
                result = catalog;

                catalog.getDbOrDdlException(anyString);
                minTimes = 0;
                result = new Delegate<Database>() {
                    public Database lookup(String name) {
                        return submissionDbs.getOrDefault(name, db);
                    }
                };
            }
        };
    }

    @After
    public void done() {
        if (rootDir != null) {
            try {
                Files.walk(Paths.get(Config.tmp_dir),
                           FileVisitOption.FOLLOW_LINKS).sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
            } catch (IOException e) {
                // TODO Auto-generated catch block
                e.printStackTrace();
            }
        }
    }

    private void initSubmissionTest() throws Exception {
        handler = new BackupHandler(env);
        db = new Database(201L, CatalogMocker.TEST_DB_NAME);
        submissionDbs.put(CatalogMocker.TEST_DB_NAME, db);
    }

    private Repository addRepository(String name, long id) {
        Repository repo = Mockito.mock(Repository.class);
        Mockito.when(repo.getName()).thenReturn(name);
        Mockito.when(repo.getId()).thenReturn(id);
        Assert.assertTrue(handler.getRepoMgr().addAndInitRepoIfNotExist(repo, true).ok());
        return repo;
    }

    private BackupCommand backupCommand(String dbName, String repoName) {
        return new BackupCommand(new LabelNameInfo(dbName, "snapshot"), repoName,
                Lists.newArrayList(), Maps.newHashMap(), false);
    }

    @Test
    public void testIndependentBackupWhileListingSnapshots() throws Exception {
        initSubmissionTest();
        Repository slow = addRepository("slow", 101L);
        Repository fast = addRepository("fast", 102L);
        Mockito.when(fast.listSnapshots(Mockito.anyList())).thenReturn(Status.OK);
        Database other = new Database(202L, "other");
        submissionDbs.put("other", other);

        CountDownLatch listing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Mockito.when(slow.listSnapshots(Mockito.anyList())).thenAnswer(invocation -> {
            listing.countDown();
            Assert.assertTrue(release.await(30, TimeUnit.SECONDS));
            return Status.OK;
        });

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            BackupCommand first = backupCommand(CatalogMocker.TEST_DB_NAME, "slow");
            Future<?> pending = executor.submit(() -> {
                handler.process(first);
                return null;
            });
            try {
                Assert.assertTrue(listing.await(10, TimeUnit.SECONDS));
                handler.process(backupCommand("other", "fast"));
                Assert.assertEquals(102L, handler.getJob(other.getId()).getRepoId());
            } finally {
                release.countDown();
                pending.get(10, TimeUnit.SECONDS);
            }
            Assert.assertEquals(101L, handler.getJob(db.getId()).getRepoId());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testConflictingSubmissionsWaitForJobRegistration() throws Exception {
        initSubmissionTest();
        Repository slow = addRepository("slow", 101L);
        Repository other = addRepository("other", 102L);
        Mockito.when(other.listSnapshots(Mockito.anyList())).thenReturn(Status.OK);
        Database independent = new Database(202L, "independent");
        submissionDbs.put("independent", independent);
        RestoreCommand restore = Mockito.mock(RestoreCommand.class);
        Mockito.when(restore.getRepoName()).thenReturn("other");
        Mockito.when(restore.getDbName()).thenReturn(CatalogMocker.TEST_DB_NAME);
        FutureTask<DdlException> sameDb = new FutureTask<>(() ->
                Assert.assertThrows(DdlException.class, () -> handler.process(restore)));
        FutureTask<DdlException> sameRepo = new FutureTask<>(() ->
                Assert.assertThrows(DdlException.class, () -> handler.dropRepository("slow")));
        Thread restoreThread = new Thread(sameDb);
        Thread dropThread = new Thread(sameRepo);
        Mockito.when(slow.listSnapshots(Mockito.anyList())).thenAnswer(invocation -> {
            restoreThread.start();
            dropThread.start();
            // Both waiters must block before the new job is visible.
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                    restoreThread.getState() == Thread.State.TIMED_WAITING
                            && dropThread.getState() == Thread.State.TIMED_WAITING);
            // The restore waiting for our database must not reserve its repository.
            handler.process(backupCommand("independent", "other"));
            Assert.assertEquals(102L, handler.getJob(independent.getId()).getRepoId());
            return Status.OK;
        });

        try {
            handler.process(backupCommand(CatalogMocker.TEST_DB_NAME, "slow"));
            Assert.assertTrue(sameDb.get(5, TimeUnit.SECONDS).getMessage().contains("Can only run one"));
            Assert.assertTrue(sameRepo.get(5, TimeUnit.SECONDS).getMessage().contains("Can not drop it"));
        } finally {
            sameDb.cancel(true);
            sameRepo.cancel(true);
        }
    }

    @Test
    public void testFailedListingReleasesBothResources() throws Exception {
        initSubmissionTest();
        Repository repo = addRepository("repo", 101L);
        Mockito.when(repo.listSnapshots(Mockito.anyList()))
                .thenReturn(new Status(Status.ErrCode.COMMON_ERROR, "listing failed"), Status.OK);
        BackupCommand command = backupCommand(CatalogMocker.TEST_DB_NAME, "repo");
        DdlException failure = Assert.assertThrows(DdlException.class, () -> handler.process(command));
        Assert.assertTrue(failure.getMessage().contains("listing failed"));
        Assert.assertNull(handler.getJob(db.getId()));
        handler.process(command);
        Assert.assertEquals(101L, handler.getJob(db.getId()).getRepoId());
    }

    private FutureTask<DdlException> backupWaiter() {
        BackupCommand command = backupCommand(CatalogMocker.TEST_DB_NAME, "repo");
        return new FutureTask<>(() -> Assert.assertThrows(DdlException.class, () -> handler.process(command)));
    }

    private void startAndWaitForContention(FutureTask<DdlException> waiter) {
        Thread thread = new Thread(waiter, "waiting-backup");
        thread.start();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                thread.getState() == Thread.State.TIMED_WAITING
                        && Arrays.stream(thread.getStackTrace()).anyMatch(frame ->
                                frame.getClassName().equals(BackupHandler.class.getName())
                                        && frame.getMethodName().equals("acquireSubmission")));
    }

    @Test
    public void testRepositoryDroppedWhileWaiting() throws Exception {
        initSubmissionTest();
        Repository repo = addRepository("repo", 101L);
        Mockito.when(repo.listSnapshots(Mockito.anyList())).thenReturn(Status.OK);
        FutureTask<DdlException> waiter = backupWaiter();
        // DROP holds the reservation and is about to call removeRepo, but the old instance is still visible.
        Mockito.when(repo.getName()).thenAnswer(invocation -> {
            startAndWaitForContention(waiter);
            return "repo";
        });
        try {
            handler.dropRepository("repo");
            DdlException failure = waiter.get(5, TimeUnit.SECONDS);
            Assert.assertTrue(failure.getMessage().contains("Repository repo does not exist"));
            Mockito.verify(repo, Mockito.never()).listSnapshots(Mockito.anyList());
        } finally {
            waiter.cancel(true);
        }
    }

    @Test
    public void testRecreatedDatabaseCannotUseOldReservation() throws Exception {
        initSubmissionTest();
        Repository repo = addRepository("repo", 101L);
        Mockito.when(repo.listSnapshots(Mockito.anyList())).thenReturn(Status.OK);
        Repository owner = addRepository("owner", 102L);
        FutureTask<DdlException> waiter = backupWaiter();
        Mockito.when(owner.listSnapshots(Mockito.anyList())).thenAnswer(invocation -> {
            startAndWaitForContention(waiter);
            submissionDbs.put(CatalogMocker.TEST_DB_NAME, new Database(202L, CatalogMocker.TEST_DB_NAME));
            return new Status(Status.ErrCode.COMMON_ERROR, "owner failed");
        });
        try {
            BackupCommand first = backupCommand(CatalogMocker.TEST_DB_NAME, "owner");
            DdlException failure = Assert.assertThrows(DdlException.class, () -> handler.process(first));
            Assert.assertTrue(failure.getMessage().contains("owner failed"));
            Assert.assertTrue(waiter.get(5, TimeUnit.SECONDS).getMessage().contains("changed while waiting"));
            Mockito.verify(repo, Mockito.never()).listSnapshots(Mockito.anyList());
        } finally {
            waiter.cancel(true);
        }
    }

    @Test
    public void testSubmissionTimeoutWhileRepositoryReserved() throws Exception {
        initSubmissionTest();
        Repository repo = addRepository("repo", 101L);
        addRepository("other", 102L);
        FutureTask<DdlException> waiter = backupWaiter();
        Mockito.when(repo.listSnapshots(Mockito.anyList())).thenAnswer(invocation -> {
            long start = System.nanoTime();
            startAndWaitForContention(waiter);
            // Wake the waiter halfway through the 10s budget without freeing the conflicting key.
            Assert.assertThrows(TimeoutException.class, () -> waiter.get(5, TimeUnit.SECONDS));
            handler.dropRepository("other");
            DdlException failure = waiter.get(8, TimeUnit.SECONDS);
            Assert.assertTrue(failure.getMessage().contains("Another backup or restore job is being submitted"));
            Assert.assertTrue(System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(10));
            return Status.OK;
        });
        try {
            handler.process(backupCommand(CatalogMocker.TEST_DB_NAME, "repo"));
            Assert.assertEquals(101L, handler.getJob(db.getId()).getRepoId());
        } finally {
            waiter.cancel(true);
        }
    }

    @Test
    public void testInit() {
        handler = new BackupHandler(env);
        handler.runAfterCatalogReady();

        File backupDir = new File(BackupHandler.BACKUP_ROOT_DIR.toString());
        Assert.assertTrue(backupDir.exists());
    }

    @Test
    public void testCreateAndDropRepository() throws Exception {
        new Expectations() {
            {
                editLog.logCreateRepository((Repository) any);
                minTimes = 0;
                result = new Delegate() {
                    public void logCreateRepository(Repository repo) {

                    }
                };

                editLog.logDropRepository(anyString);
                minTimes = 0;
                result = new Delegate() {
                    public void logDropRepository(String repoName) {

                    }
                };
            }
        };

        new MockUp<Repository>() {
            @Mock
            public Status initRepository() {
                return Status.OK;
            }

            @Mock
            public Status listSnapshots(List<String> snapshotNames) {
                snapshotNames.add("ss2");
                return Status.OK;
            }

            @Mock
            public Status getSnapshotInfoFile(String label, String backupTimestamp, List<BackupJobInfo> infos) throws Exception {
                OlapTable tbl = (OlapTable) db.getTableOrMetaException(CatalogMocker.TEST_TBL_NAME);
                List<Table> tbls = Lists.newArrayList();
                tbls.add(tbl);
                List<Resource> resources = Lists.newArrayList();
                BackupMeta backupMeta = new BackupMeta(tbls, resources);
                Map<Long, SnapshotInfo> snapshotInfos = Maps.newHashMap();
                for (Partition part : tbl.getPartitions()) {
                    for (MaterializedIndex idx : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                        for (Tablet tablet : idx.getTablets()) {
                            List<String> files = Lists.newArrayList();
                            SnapshotInfo sinfo = new SnapshotInfo(db.getId(), tbl.getId(), part.getId(), idx.getId(),
                                    tablet.getId(), -1, 0, "./path", files);
                            snapshotInfos.put(tablet.getId(), sinfo);
                        }
                    }
                }

                BackupJobInfo info = BackupJobInfo.fromCatalog(System.currentTimeMillis(),
                        "ss2", CatalogMocker.TEST_DB_NAME,
                        CatalogMocker.TEST_DB_ID, BackupCommand.BackupContent.ALL,
                        backupMeta, snapshotInfos, null);
                infos.add(info);
                return Status.OK;
            }
        };

        new Expectations() {
            {
                brokerMgr.containsBroker(anyString);
                minTimes = 0;
                result = true;
            }
        };

        // add repo
        handler = new BackupHandler(env);
        StorageBackend storageBackend = new StorageBackend("broker", "bos://location",
                StorageBackend.StorageType.BROKER, Maps.newHashMap());

        CreateRepositoryCommand command = new CreateRepositoryCommand(false, "repo", storageBackend);
        handler.createRepository(command);

        // process backup
        List<TableRefInfo> tableRefInfos = Lists.newArrayList();
        tableRefInfos.add(new TableRefInfo(new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, CatalogMocker.TEST_DB_NAME,
                CatalogMocker.TEST_TBL_NAME), null, null, null, null, null, null, null));
        Map<String, String> properties = Maps.newHashMap();
        properties.put("backup_timestamp", "2018-08-08-08-08-08");
        boolean isExclude = false;
        BackupCommand backupCommand = new BackupCommand(new LabelNameInfo(CatalogMocker.TEST_DB_NAME, "label1"), "repo", tableRefInfos, properties, isExclude);
        handler.process(backupCommand);

        // handleFinishedSnapshotTask
        BackupJob backupJob = (BackupJob) handler.getJob(CatalogMocker.TEST_DB_ID);
        SnapshotTask snapshotTask = new SnapshotTask(null, 0, 0, backupJob.getJobId(), CatalogMocker.TEST_DB_ID, 0, 0,
                0, 0, 0, 0, 1, false);
        TFinishTaskRequest request = new TFinishTaskRequest();
        List<String> snapshotFiles = Lists.newArrayList();
        request.setSnapshotFiles(snapshotFiles);
        request.setSnapshotPath("./snapshot/path");
        request.setTaskStatus(new TStatus(TStatusCode.OK));
        handler.handleFinishedSnapshotTask(snapshotTask, request);

        // handleFinishedSnapshotUploadTask
        Map<String, String> srcToDestPath = Maps.newHashMap();
        UploadTask uploadTask = new UploadTask(null, 0, 0, backupJob.getJobId(), CatalogMocker.TEST_DB_ID,
                srcToDestPath, null, null, StorageBackend.StorageType.BROKER, "");
        request = new TFinishTaskRequest();
        Map<Long, List<String>> tabletFiles = Maps.newHashMap();
        request.setTabletFiles(tabletFiles);
        request.setTaskStatus(new TStatus(TStatusCode.OK));
        handler.handleFinishedSnapshotUploadTask(uploadTask, request);

        // cancel backup
        handler.cancel(new CancelBackupCommand(CatalogMocker.TEST_DB_NAME, false));

        // process restore
        List<TableRefInfo> tableRefInfos2 = Lists.newArrayList();
        tableRefInfos2.add(new TableRefInfo(new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, CatalogMocker.TEST_DB_NAME,
                CatalogMocker.TEST_TBL_NAME), null, null, null, null, null, null, null));
        Map<String, String> properties02 = Maps.newHashMap();
        properties02.put("backup_timestamp", "2018-08-08-08-08-08");
        boolean isExclude02 = false;
        RestoreCommand restoreCommand = new RestoreCommand(new LabelNameInfo(CatalogMocker.TEST_DB_NAME, "ss2"), "repo", tableRefInfos2, properties02, isExclude02);
        restoreCommand.analyzeProperties();
        handler.process(restoreCommand);

        // handleFinishedSnapshotTask
        RestoreJob restoreJob = (RestoreJob) handler.getJob(CatalogMocker.TEST_DB_ID);
        snapshotTask = new SnapshotTask(null, 0, 0, restoreJob.getJobId(), CatalogMocker.TEST_DB_ID,
                0, 0, 0, 0, 0, 0, 1, true);
        request = new TFinishTaskRequest();
        request.setSnapshotPath("./snapshot/path");
        request.setTaskStatus(new TStatus(TStatusCode.OK));
        handler.handleFinishedSnapshotTask(snapshotTask, request);

        // handleDownloadSnapshotTask
        DownloadTask downloadTask = new DownloadTask(null, 0, 0, restoreJob.getJobId(), CatalogMocker.TEST_DB_ID,
                srcToDestPath, null, null, StorageBackend.StorageType.BROKER, "", "");
        request = new TFinishTaskRequest();
        List<Long> downloadedTabletIds = Lists.newArrayList();
        request.setDownloadedTabletIds(downloadedTabletIds);
        request.setTaskStatus(new TStatus(TStatusCode.OK));
        handler.handleDownloadSnapshotTask(downloadTask, request);

        // handleDirMoveTask
        DirMoveTask dirMoveTask = new DirMoveTask(null, 0, 0, restoreJob.getJobId(), CatalogMocker.TEST_DB_ID, 0, 0, 0,
                0, "", 0, true);
        request = new TFinishTaskRequest();
        request.setTaskStatus(new TStatus(TStatusCode.OK));
        handler.handleDirMoveTask(dirMoveTask, request);

        // cancel restore
        handler.cancel(new CancelBackupCommand(CatalogMocker.TEST_DB_NAME, true));

        // drop repo
        handler.dropRepository("repo");
    }
}
