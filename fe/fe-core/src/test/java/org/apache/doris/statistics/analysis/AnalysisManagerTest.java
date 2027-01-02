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

package org.apache.doris.statistics.analysis;

import org.apache.doris.analysis.AnalyzeProperties;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.LocalTabletInvertedIndex;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RecyclePartitionParam;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.commands.AnalyzeTableCommand;
import org.apache.doris.nereids.trees.plans.commands.KillAnalyzeJobCommand;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.MoreFieldsThread;
import org.apache.doris.persist.AnalyzeDeletionLog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.TableStatsDeletionLog;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.analysis.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.analysis.AnalysisInfo.AnalysisType;
import org.apache.doris.statistics.analysis.AnalysisInfo.JobType;
import org.apache.doris.statistics.analysis.AnalysisInfo.ScheduleType;
import org.apache.doris.statistics.repository.ColStatsData;
import org.apache.doris.statistics.util.DBObjects;
import org.apache.doris.statistics.util.StatisticsUtil;
import org.apache.doris.thrift.TQueryColumn;
import org.apache.doris.thrift.TStorageMedium;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

// CHECKSTYLE OFF
public class AnalysisManagerTest {
    @Test
    public void testBuildAnalysisJobInfoCollectHotValueDefault() {
        AnalysisManager manager = new AnalysisManager();
        Env env = Mockito.mock(Env.class);
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getNextId()).thenReturn(1L, 2L, 3L, 4L);

            AnalysisInfo fullOnce = manager.buildAnalysisJobInfo(
                    mockAnalyzeCommand(AnalysisMethod.FULL, ScheduleType.ONCE, false, false));
            Assertions.assertFalse(fullOnce.collectHotValue);

            AnalysisInfo samplePeriod = manager.buildAnalysisJobInfo(
                    mockAnalyzeCommand(AnalysisMethod.SAMPLE, ScheduleType.PERIOD, false, true));
            Assertions.assertTrue(samplePeriod.collectHotValue);

            AnalysisInfo automatic = manager.buildAnalysisJobInfo(
                    mockAnalyzeCommand(AnalysisMethod.FULL, ScheduleType.AUTOMATIC, false, true));
            Assertions.assertFalse(automatic.collectHotValue);

            AnalysisInfo automaticSample = manager.buildAnalysisJobInfo(
                    mockAnalyzeCommand(AnalysisMethod.SAMPLE, ScheduleType.AUTOMATIC, false, true));
            Assertions.assertTrue(automaticSample.collectHotValue);

            AnalysisInfo explicitAutomatic = manager.buildAnalysisJobInfo(
                    mockAnalyzeCommand(AnalysisMethod.FULL, ScheduleType.AUTOMATIC, true, false));
            Assertions.assertFalse(explicitAutomatic.collectHotValue);
        }
    }

    @Test
    public void testBuildAnalysisJobInfoAutoSampleCommandCollectsHotValue() {
        AnalysisManager manager = new AnalysisManager();
        Env env = Mockito.mock(Env.class);
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getNextId()).thenReturn(1L);

            Map<String, String> properties = new HashMap<>();
            properties.put(AnalyzeProperties.PROPERTY_SYNC, "false");
            properties.put(AnalyzeProperties.PROPERTY_ANALYSIS_TYPE, AnalysisType.FUNDAMENTALS.toString());
            properties.put(AnalyzeProperties.PROPERTY_AUTOMATIC, "true");
            properties.put(AnalyzeProperties.PROPERTY_SAMPLE_ROWS, "100");
            AnalyzeTableCommand command = Mockito.spy(new AnalyzeTableCommand(
                    new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, "testDb", "testTbl"),
                    null, ImmutableList.of("testCol"), new AnalyzeProperties(properties)));
            TableIf table = Mockito.mock(TableIf.class);
            Mockito.when(table.getId()).thenReturn(30001L);
            Mockito.when(table.getColumnIndexPairs(Mockito.any()))
                    .thenReturn(Collections.singleton(Pair.of("testTbl", "testCol")));
            Mockito.doReturn(table).when(command).getTable();
            Mockito.doReturn(10001L).when(command).getCatalogId();
            Mockito.doReturn(20001L).when(command).getDbId();

            AnalysisInfo analysisInfo = manager.buildAnalysisJobInfo(command);
            Assertions.assertEquals(ScheduleType.AUTOMATIC, analysisInfo.scheduleType);
            Assertions.assertEquals(AnalysisMethod.SAMPLE, analysisInfo.analysisMethod);
            Assertions.assertTrue(analysisInfo.collectHotValue);
        }
    }

    @Test
    public void testUpdateTaskStatus() {
        BaseAnalysisTask task1 = Mockito.mock(BaseAnalysisTask.class);
        BaseAnalysisTask task2 = Mockito.mock(BaseAnalysisTask.class);

        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        Mockito.doNothing().when(manager).logCreateAnalysisTask(Mockito.any());
        Mockito.doNothing().when(manager).logCreateAnalysisJob(Mockito.any());
        Mockito.doNothing().when(manager).updateTableStats(Mockito.any());

        AnalysisInfo job = new AnalysisInfoBuilder().setJobId(1)
                .setState(AnalysisState.PENDING).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(AnalysisInfo.JobType.MANUAL).build();
        AnalysisInfo taskInfo1 = new AnalysisInfoBuilder().setJobId(1)
                .setTaskId(2).setJobType(JobType.MANUAL).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setState(AnalysisState.PENDING).build();
        AnalysisInfo taskInfo2 = new AnalysisInfoBuilder().setJobId(1)
                .setTaskId(3).setAnalysisType(AnalysisType.FUNDAMENTALS).setJobType(JobType.MANUAL)
                .setState(AnalysisState.PENDING).build();
        manager.replayCreateAnalysisJob(job);
        manager.replayCreateAnalysisTask(taskInfo1);
        manager.replayCreateAnalysisTask(taskInfo2);
        Map<Long, BaseAnalysisTask> tasks = new HashMap<>();

        task1.info = taskInfo1;
        task2.info = taskInfo2;
        tasks.put(2L, task1);
        tasks.put(3L, task2);
        manager.addToJobIdTasksMap(1, tasks);

        Assertions.assertEquals(job.state, AnalysisState.PENDING);
        manager.updateTaskStatus(taskInfo1, AnalysisState.RUNNING, "", 0);
        Assertions.assertEquals(job.state, AnalysisState.RUNNING);
        manager.updateTaskStatus(taskInfo2, AnalysisState.RUNNING, "", 0);
        Assertions.assertEquals(job.state, AnalysisState.RUNNING);
        manager.updateTaskStatus(taskInfo1, AnalysisState.FINISHED, "", 0);
        Assertions.assertEquals(job.state, AnalysisState.RUNNING);
        manager.updateTaskStatus(taskInfo2, AnalysisState.FINISHED, "", 0);
        Assertions.assertEquals(job.state, AnalysisState.FINISHED);
    }

    @Test
    public void testUpdateTaskStatusPreservesSkipMessage() {
        // Verify that a subsequent updateTaskStatus(FINISHED, "") call (e.g. from
        // flushBuffer) does NOT wipe a previously-set skip message on info.message,
        // and that job.message only accumulates the skip reason once.
        BaseAnalysisTask task1 = Mockito.mock(BaseAnalysisTask.class);

        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        Mockito.doNothing().when(manager).logCreateAnalysisTask(Mockito.any());
        Mockito.doNothing().when(manager).logCreateAnalysisJob(Mockito.any());
        Mockito.doNothing().when(manager).updateTableStats(Mockito.any());

        AnalysisInfo job = new AnalysisInfoBuilder().setJobId(10)
                .setState(AnalysisState.PENDING).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(AnalysisInfo.JobType.MANUAL).build();
        AnalysisInfo taskInfo = new AnalysisInfoBuilder().setJobId(10)
                .setTaskId(11).setJobType(JobType.MANUAL).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setColName("big_str").setState(AnalysisState.PENDING).build();
        manager.replayCreateAnalysisJob(job);
        manager.replayCreateAnalysisTask(taskInfo);

        task1.info = taskInfo;
        Map<Long, BaseAnalysisTask> tasks = new HashMap<>();
        tasks.put(11L, task1);
        manager.addToJobIdTasksMap(10, tasks);

        String skipMsg = "Column [big_str] has row(s) whose byte length exceeds 1024"
                + " (Config.statistics_max_string_column_length), skip collecting statistics for this column.";
        manager.updateTaskStatus(taskInfo, AnalysisState.FINISHED, skipMsg, 0);
        Assertions.assertEquals(skipMsg, taskInfo.message);
        Assertions.assertTrue(job.message != null && job.message.contains(skipMsg),
                "expected skip msg in job.message, got: " + job.message);
        String firstJobMessage = job.message;

        // Simulate flushBuffer replay: subsequent FINISHED with empty message should
        // NOT wipe info.message NOR re-append skip reason.
        manager.updateTaskStatus(taskInfo, AnalysisState.FINISHED, "", 0);
        Assertions.assertEquals(skipMsg, taskInfo.message);
        Assertions.assertEquals(firstJobMessage, job.message,
                "job.message should not accumulate again on empty-message update");
    }

    @Test
    public void testUpdateTaskStatusAccumulatesMultipleSkipMessages() {
        // Two string columns get skipped -> job.message must contain both entries keyed
        // by their respective colName, and repeated flushBuffer (FINISHED,"") replays
        // must NOT duplicate them.
        BaseAnalysisTask task1 = Mockito.mock(BaseAnalysisTask.class);
        BaseAnalysisTask task2 = Mockito.mock(BaseAnalysisTask.class);

        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        Mockito.doNothing().when(manager).logCreateAnalysisTask(Mockito.any());
        Mockito.doNothing().when(manager).logCreateAnalysisJob(Mockito.any());
        Mockito.doNothing().when(manager).updateTableStats(Mockito.any());

        AnalysisInfo job = new AnalysisInfoBuilder().setJobId(20)
                .setState(AnalysisState.PENDING).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(AnalysisInfo.JobType.MANUAL).build();
        AnalysisInfo ti1 = new AnalysisInfoBuilder().setJobId(20).setTaskId(21)
                .setColName("s1").setJobType(JobType.MANUAL)
                .setAnalysisType(AnalysisType.FUNDAMENTALS).setState(AnalysisState.PENDING).build();
        AnalysisInfo ti2 = new AnalysisInfoBuilder().setJobId(20).setTaskId(22)
                .setColName("s2").setJobType(JobType.MANUAL)
                .setAnalysisType(AnalysisType.FUNDAMENTALS).setState(AnalysisState.PENDING).build();
        manager.replayCreateAnalysisJob(job);
        manager.replayCreateAnalysisTask(ti1);
        manager.replayCreateAnalysisTask(ti2);
        task1.info = ti1;
        task2.info = ti2;
        Map<Long, BaseAnalysisTask> tasks = new HashMap<>();
        tasks.put(21L, task1);
        tasks.put(22L, task2);
        manager.addToJobIdTasksMap(20, tasks);

        String skip1 = "Column [s1] has row(s) whose byte length exceeds 1024 ...";
        String skip2 = "Column [s2] has row(s) whose byte length exceeds 1024 ...";
        manager.updateTaskStatus(ti1, AnalysisState.FINISHED, skip1, 0);
        manager.updateTaskStatus(ti2, AnalysisState.FINISHED, skip2, 0);
        Assertions.assertNotNull(job.message);
        Assertions.assertTrue(job.message.contains("s1:[" + skip1 + "]"),
                "expected s1 skip in job.message, got: " + job.message);
        Assertions.assertTrue(job.message.contains("s2:[" + skip2 + "]"),
                "expected s2 skip in job.message, got: " + job.message);
        String afterFirstRound = job.message;

        // Simulate flushBuffer replay with empty message for both tasks. Neither entry
        // should be duplicated.
        manager.updateTaskStatus(ti1, AnalysisState.FINISHED, "", 0);
        manager.updateTaskStatus(ti2, AnalysisState.FINISHED, "", 0);
        Assertions.assertEquals(afterFirstRound, job.message,
                "job.message must remain stable across flushBuffer replays");
        Assertions.assertEquals(skip1, ti1.message);
        Assertions.assertEquals(skip2, ti2.message);
    }

    @Test
    public void testUpdateTaskStatusClearsSharedPartitionUpdateRowsOnFailure() {
        BaseAnalysisTask task1 = Mockito.mock(BaseAnalysisTask.class);
        BaseAnalysisTask task2 = Mockito.mock(BaseAnalysisTask.class);

        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        Mockito.doNothing().when(manager).logCreateAnalysisTask(Mockito.any());
        Mockito.doNothing().when(manager).logCreateAnalysisJob(Mockito.any());
        Mockito.doNothing().when(manager).updateTableStats(Mockito.any());

        ConcurrentMap<Long, Long> partitionRows = new ConcurrentHashMap<>();
        partitionRows.put(1L, 10L);
        partitionRows.put(2L, 20L);
        AnalysisInfo job = new AnalysisInfoBuilder().setJobId(1).setPartitionUpdateRows(partitionRows)
                .setState(AnalysisState.PENDING).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(AnalysisInfo.JobType.MANUAL).build();
        AnalysisInfo taskInfo1 = new AnalysisInfoBuilder(job).setJobId(1).setTaskId(2)
                .setJobType(JobType.MANUAL).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setState(AnalysisState.PENDING).build();
        AnalysisInfo taskInfo2 = new AnalysisInfoBuilder(job).setJobId(1).setTaskId(3)
                .setJobType(JobType.MANUAL).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setState(AnalysisState.PENDING).build();
        // Tasks share the job's partitionUpdateRows map instead of deep-copying it.
        Assertions.assertSame(job.partitionUpdateRows, taskInfo1.partitionUpdateRows);
        Assertions.assertSame(job.partitionUpdateRows, taskInfo2.partitionUpdateRows);

        manager.replayCreateAnalysisJob(job);
        manager.replayCreateAnalysisTask(taskInfo1);
        manager.replayCreateAnalysisTask(taskInfo2);
        task1.info = taskInfo1;
        task2.info = taskInfo2;
        Map<Long, BaseAnalysisTask> tasks = new HashMap<>();
        tasks.put(2L, task1);
        tasks.put(3L, task2);
        manager.addToJobIdTasksMap(1, tasks);

        // Job still running (task2 pending): the shared map must survive.
        manager.updateTaskStatus(taskInfo1, AnalysisState.FAILED, "err1", 0);
        Assertions.assertFalse(job.partitionUpdateRows.isEmpty());
        // Job reached terminal (FAILED) state: the shared map is cleared exactly once,
        // releasing the memory held by the job and all its task records at once.
        manager.updateTaskStatus(taskInfo2, AnalysisState.FAILED, "err2", 0);
        Assertions.assertEquals(AnalysisState.FAILED, job.state);
        Assertions.assertTrue(job.partitionUpdateRows.isEmpty());
    }

    @Test
    public void testPartitionUpdateRowsJobSnapshotNotAliased() {
        // The job must own an independent snapshot of the table stats' partition update
        // rows: tasks share it and it is cleared at the job terminal state, so it must
        // not alias the TableStatsMeta map or that clear would wipe it.
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        ConcurrentMap<Long, Long> tableStatsRows = new ConcurrentHashMap<>();
        tableStatsRows.put(1L, 10L);
        tableStatsRows.put(2L, 20L);
        TableStatsMeta tableStatsStatus = new TableStatsMeta();
        tableStatsStatus.partitionUpdateRows = tableStatsRows;
        Mockito.doReturn(tableStatsStatus).when(manager).findTableStatsStatus(30001L);

        Env env = Mockito.mock(Env.class);
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getNextId()).thenReturn(1L);

            AnalysisInfo job = manager.buildAnalysisJobInfo(
                    mockAnalyzeCommand(AnalysisMethod.FULL, ScheduleType.ONCE, false, false));
            Assertions.assertNotSame(tableStatsRows, job.partitionUpdateRows);
            Assertions.assertEquals(tableStatsRows, job.partitionUpdateRows);
        }
    }

    @Test
    public void testUpdateTableStatsClearsSharedMapOnThrow() {
        // updateTableStats must clear the shared map even when the stats update fails
        // (e.g. the table is dropped), so the terminal job does not leak memory.
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        ConcurrentMap<Long, Long> partitionRows = new ConcurrentHashMap<>();
        partitionRows.put(1L, 10L);
        AnalysisInfo jobInfo = new AnalysisInfoBuilder().setJobId(1).setPartitionUpdateRows(partitionRows)
                .setState(AnalysisState.FINISHED).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(AnalysisInfo.JobType.MANUAL).build();
        try (MockedStatic<StatisticsUtil> suStatic = Mockito.mockStatic(StatisticsUtil.class)) {
            suStatic.when(() -> StatisticsUtil.findTable(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong()))
                    .thenThrow(new RuntimeException("table gone"));
            Assertions.assertThrows(RuntimeException.class, () -> manager.updateTableStats(jobInfo));
        }
        Assertions.assertTrue(partitionRows.isEmpty(),
                "shared map must be cleared even when updateTableStats throws");
    }

    @Test
    public void testHandleKillAnalyzeJobClearsSharedPartitionUpdateRows() throws DdlException {
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        ConcurrentMap<Long, Long> partitionRows = new ConcurrentHashMap<>();
        partitionRows.put(1L, 10L);
        partitionRows.put(2L, 20L);
        AnalysisInfo job = new AnalysisInfoBuilder().setJobId(1).setPartitionUpdateRows(partitionRows)
                .setCatalogId(10001L).setDBId(20001L).setTblId(30001L)
                .setState(AnalysisState.RUNNING).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(AnalysisInfo.JobType.MANUAL).build();
        AnalysisInfo taskInfo = new AnalysisInfoBuilder(job).setJobId(1).setTaskId(2)
                .setState(AnalysisState.RUNNING).setJobType(JobType.MANUAL)
                .setAnalysisType(AnalysisType.FUNDAMENTALS).build();
        // Tasks share the job's partitionUpdateRows map.
        Assertions.assertSame(job.partitionUpdateRows, taskInfo.partitionUpdateRows);
        job.recordCollectionTime("k", "2025-01-01 00:00:00", ZoneOffset.UTC, 7);
        Assertions.assertNotNull(job.collectionTime("k"));

        BaseAnalysisTask task = Mockito.mock(BaseAnalysisTask.class);
        task.info = taskInfo;
        Mockito.when(task.getJobId()).thenReturn(1L);
        Map<Long, BaseAnalysisTask> tasks = new HashMap<>();
        tasks.put(2L, task);
        manager.addToJobIdTasksMap(1, tasks);
        manager.replayCreateAnalysisJob(job);
        manager.replayCreateAnalysisTask(taskInfo);

        ConnectContext ctx = new ConnectContext();
        MoreFieldsThread.setConnectContext(ctx);
        Env env = Mockito.mock(Env.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any())).thenReturn(true);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        DBObjects dbObjects = new DBObjects(Mockito.mock(CatalogIf.class), Mockito.mock(DatabaseIf.class),
                Mockito.mock(TableIf.class));
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                MockedStatic<StatisticsUtil> suStatic = Mockito.mockStatic(StatisticsUtil.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            suStatic.when(() -> StatisticsUtil.convertIdToObjects(10001L, 20001L, 30001L))
                    .thenReturn(dbObjects);
            manager.handleKillAnalyzeJob(new KillAnalyzeJobCommand(1));
        }
        MoreFieldsThread.removeConnectContext();
        Assertions.assertEquals(AnalysisState.FAILED, job.state);
        Assertions.assertNull(job.collectionTime("k"));
        job.recordCollectionTime("late", "2025-01-01 00:00:00", ZoneOffset.UTC, 7);
        Assertions.assertNull(job.collectionTime("late"));
        Assertions.assertTrue(partitionRows.isEmpty(),
                "shared map must be cleared when a running job is killed");
    }

    @Test
    public void testHandleKillAnalyzeJobWithEvictedJobRecord() throws DdlException {
        // The job record may have been evicted from analysisJobInfoMap while the job was
        // still running: killing it must not NPE and must still cancel its running tasks.
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        AnalysisInfo job = new AnalysisInfoBuilder().setJobId(1).setPartitionUpdateRows(new ConcurrentHashMap<>())
                .setCatalogId(10001L).setDBId(20001L).setTblId(30001L)
                .setState(AnalysisState.RUNNING).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(AnalysisInfo.JobType.MANUAL).build();
        AnalysisInfo taskInfo = new AnalysisInfoBuilder(job).setJobId(1).setTaskId(2)
                .setState(AnalysisState.RUNNING).setJobType(JobType.MANUAL)
                .setAnalysisType(AnalysisType.FUNDAMENTALS).build();

        BaseAnalysisTask task = Mockito.mock(BaseAnalysisTask.class);
        task.info = taskInfo;
        Mockito.when(task.getJobId()).thenReturn(1L);
        Map<Long, BaseAnalysisTask> tasks = new HashMap<>();
        tasks.put(2L, task);
        manager.addToJobIdTasksMap(1, tasks);

        ConnectContext ctx = new ConnectContext();
        MoreFieldsThread.setConnectContext(ctx);
        Env env = Mockito.mock(Env.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any())).thenReturn(true);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        DBObjects dbObjects = new DBObjects(Mockito.mock(CatalogIf.class), Mockito.mock(DatabaseIf.class),
                Mockito.mock(TableIf.class));
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                MockedStatic<StatisticsUtil> suStatic = Mockito.mockStatic(StatisticsUtil.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            suStatic.when(() -> StatisticsUtil.convertIdToObjects(10001L, 20001L, 30001L))
                    .thenReturn(dbObjects);
            manager.handleKillAnalyzeJob(new KillAnalyzeJobCommand(1));
        }
        MoreFieldsThread.removeConnectContext();
        Assertions.assertEquals(AnalysisState.FAILED, taskInfo.state,
                "tasks of an evicted job must still be marked as killed");
    }

    @Test
    public void testReplayCreateAnalysisJobEvictionClearsSharedMap() {
        Config.analyze_record_limit = 2;
        AnalysisManager manager = new AnalysisManager();
        // The evicted job may still be running: its updateTaskStatus would return early
        // on the "job == null" guard and never reach the terminal-state clear, so the
        // shared map must be cleared at eviction time.
        ConcurrentMap<Long, Long> evictedRows = new ConcurrentHashMap<>();
        evictedRows.put(1L, 10L);
        manager.replayCreateAnalysisJob(new AnalysisInfoBuilder().setJobId(1)
                .setPartitionUpdateRows(evictedRows).setState(AnalysisState.RUNNING)
                .setAnalysisType(AnalysisType.FUNDAMENTALS).setJobType(JobType.MANUAL).build());
        manager.replayCreateAnalysisJob(new AnalysisInfoBuilder().setJobId(2)
                .setState(AnalysisState.RUNNING).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(JobType.MANUAL).build());
        manager.replayCreateAnalysisJob(new AnalysisInfoBuilder().setJobId(3)
                .setState(AnalysisState.RUNNING).setAnalysisType(AnalysisType.FUNDAMENTALS)
                .setJobType(JobType.MANUAL).build());
        Assertions.assertEquals(2, manager.analysisJobInfoMap.size());
        Assertions.assertTrue(manager.analysisJobInfoMap.containsKey(2L));
        Assertions.assertTrue(manager.analysisJobInfoMap.containsKey(3L));
        Assertions.assertTrue(evictedRows.isEmpty(),
                "the evicted job's shared map must be cleared at eviction");
    }

    @Test
    public void testRecordLimit1() {
        Config.analyze_record_limit = 2;
        AnalysisManager analysisManager = new AnalysisManager();
        analysisManager.replayCreateAnalysisJob(new AnalysisInfoBuilder().setJobId(1).build());
        analysisManager.replayCreateAnalysisJob(new AnalysisInfoBuilder().setJobId(2).build());
        analysisManager.replayCreateAnalysisJob(new AnalysisInfoBuilder().setJobId(3).build());
        Assertions.assertEquals(2, analysisManager.analysisJobInfoMap.size());
        Assertions.assertTrue(analysisManager.analysisJobInfoMap.containsKey(2L));
        Assertions.assertTrue(analysisManager.analysisJobInfoMap.containsKey(3L));
    }

    @Test
    public void testRecordLimit2() {
        Config.analyze_record_limit = 2;
        AnalysisManager analysisManager = new AnalysisManager();
        analysisManager.replayCreateAnalysisTask(new AnalysisInfoBuilder().setTaskId(1).build());
        analysisManager.replayCreateAnalysisTask(new AnalysisInfoBuilder().setTaskId(2).build());
        analysisManager.replayCreateAnalysisTask(new AnalysisInfoBuilder().setTaskId(3).build());
        Assertions.assertEquals(2, analysisManager.analysisTaskInfoMap.size());
        Assertions.assertTrue(analysisManager.analysisTaskInfoMap.containsKey(2L));
        Assertions.assertTrue(analysisManager.analysisTaskInfoMap.containsKey(3L));
    }

    @Test
    public void testAddQuerySlotToQueue() throws DdlException {
        AnalysisManager analysisManager = new AnalysisManager();
        InternalCatalog testCatalog = new InternalCatalog();
        Database db = new Database(100, "testDb");
        testCatalog.unprotectCreateDb(db);
        Column column1 = new Column("placeholder", PrimitiveType.INT);
        Column column2 = new Column("placeholder", PrimitiveType.INT);
        Column column3 = new Column("test", PrimitiveType.INT);
        List<Column> schema = new ArrayList<>();
        schema.add(column1);
        OlapTable table = new OlapTable(200, "testTable", schema, null, null, null);
        db.createTableWithLock(table, true, false);

        OlapTable spyTable = Mockito.spy(table);
        Database spyDb = Mockito.spy(db);
        Mockito.doReturn(spyDb).when(spyTable).getDatabase();
        Mockito.doReturn(testCatalog).when(spyDb).getCatalog();

        SlotReference slot1 = new SlotReference(new ExprId(1), "slot1", IntegerType.INSTANCE, true,
                new ArrayList<>(), spyTable, column1, spyTable, column1, ImmutableList.of());
        SlotReference slot2 = new SlotReference(new ExprId(2), "slot2", IntegerType.INSTANCE, true,
                new ArrayList<>(), spyTable, column2, spyTable, column2, ImmutableList.of());
        SlotReference slot3 = new SlotReference(new ExprId(3), "slot3", IntegerType.INSTANCE, true,
                new ArrayList<>(), spyTable, column3, spyTable, column3, ImmutableList.of());
        Set<Slot> set1 = new HashSet<>();
        set1.add(slot1);
        set1.add(slot2);
        analysisManager.updateHighPriorityColumn(set1);
        Assertions.assertEquals(2, analysisManager.highPriorityColumns.size());
        QueryColumn result = analysisManager.highPriorityColumns.poll();
        Assertions.assertEquals("placeholder", result.colName);
        Assertions.assertEquals(testCatalog.getId(), result.catalogId);
        Assertions.assertEquals(db.getId(), result.dbId);
        Assertions.assertEquals(table.getId(), result.tblId);

        result = analysisManager.highPriorityColumns.poll();
        Assertions.assertEquals("placeholder", result.colName);
        Assertions.assertEquals(testCatalog.getId(), result.catalogId);
        Assertions.assertEquals(db.getId(), result.dbId);
        Assertions.assertEquals(table.getId(), result.tblId);
        Assertions.assertEquals(0, analysisManager.highPriorityColumns.size());
        Set<Slot> set2 = new HashSet<>();
        set2.add(slot3);
        for (int i = 0; i < AnalysisManager.COLUMN_QUEUE_SIZE / 2 - 1; i++) {
            analysisManager.updateHighPriorityColumn(set1);
        }
        Assertions.assertEquals(AnalysisManager.COLUMN_QUEUE_SIZE - 2, analysisManager.highPriorityColumns.size());
        analysisManager.updateHighPriorityColumn(set2);
        Assertions.assertEquals(AnalysisManager.COLUMN_QUEUE_SIZE - 1, analysisManager.highPriorityColumns.size());
        analysisManager.updateHighPriorityColumn(set2);
        Assertions.assertEquals(AnalysisManager.COLUMN_QUEUE_SIZE, analysisManager.highPriorityColumns.size());
        analysisManager.updateHighPriorityColumn(set2);
        Assertions.assertEquals(AnalysisManager.COLUMN_QUEUE_SIZE, analysisManager.highPriorityColumns.size());

        for (int i = 0; i < AnalysisManager.COLUMN_QUEUE_SIZE - 2; i++) {
            result = analysisManager.highPriorityColumns.poll();
            Assertions.assertEquals("placeholder", result.colName);
            Assertions.assertEquals(testCatalog.getId(), result.catalogId);
            Assertions.assertEquals(db.getId(), result.dbId);
            Assertions.assertEquals(table.getId(), result.tblId);
        }
        Assertions.assertEquals(2, analysisManager.highPriorityColumns.size());
        result = analysisManager.highPriorityColumns.poll();
        Assertions.assertEquals("test", result.colName);
        Assertions.assertEquals(testCatalog.getId(), result.catalogId);
        Assertions.assertEquals(db.getId(), result.dbId);
        Assertions.assertEquals(table.getId(), result.tblId);

        Assertions.assertEquals(1, analysisManager.highPriorityColumns.size());
        result = analysisManager.highPriorityColumns.poll();
        Assertions.assertEquals("test", result.colName);
        Assertions.assertEquals(testCatalog.getId(), result.catalogId);
        Assertions.assertEquals(db.getId(), result.dbId);
        Assertions.assertEquals(table.getId(), result.tblId);

        result = analysisManager.highPriorityColumns.poll();
        Assertions.assertNull(result);
    }

    @Test
    public void testMergeFollowerColumn() throws DdlException {
        AnalysisManager analysisManager = new AnalysisManager();
        QueryColumn placeholder = new QueryColumn(1, 2, 3, "placeholder");
        QueryColumn high1 = new QueryColumn(10, 20, 30, "high1");
        QueryColumn high2 = new QueryColumn(11, 21, 31, "high2");
        QueryColumn mid1 = new QueryColumn(100, 200, 300, "mid1");
        QueryColumn mid2 = new QueryColumn(101, 201, 301, "mid2");
        List<TQueryColumn> highColumns = new ArrayList<>();
        highColumns.add(high1.toThrift());
        highColumns.add(high2.toThrift());
        List<TQueryColumn> midColumns = new ArrayList<>();
        midColumns.add(mid1.toThrift());
        midColumns.add(mid2.toThrift());
        for (int i = 0; i < AnalysisManager.COLUMN_QUEUE_SIZE - 1; i++) {
            analysisManager.highPriorityColumns.offer(placeholder);
        }
        for (int i = 0; i < AnalysisManager.COLUMN_QUEUE_SIZE - 2; i++) {
            analysisManager.midPriorityColumns.offer(placeholder);
        }
        Assertions.assertEquals(AnalysisManager.COLUMN_QUEUE_SIZE - 1, analysisManager.highPriorityColumns.size());
        Assertions.assertEquals(AnalysisManager.COLUMN_QUEUE_SIZE - 2, analysisManager.midPriorityColumns.size());
        analysisManager.mergeFollowerQueryColumns(highColumns, midColumns);
        Assertions.assertEquals(AnalysisManager.COLUMN_QUEUE_SIZE, analysisManager.highPriorityColumns.size());
        Assertions.assertEquals(AnalysisManager.COLUMN_QUEUE_SIZE, analysisManager.midPriorityColumns.size());
        for (int i = 0; i < AnalysisManager.COLUMN_QUEUE_SIZE - 1; i++) {
            QueryColumn poll = analysisManager.highPriorityColumns.poll();
            Assertions.assertEquals("placeholder", poll.colName);
            Assertions.assertEquals(1, poll.catalogId);
            Assertions.assertEquals(2, poll.dbId);
            Assertions.assertEquals(3, poll.tblId);
        }
        QueryColumn poll = analysisManager.highPriorityColumns.poll();
        Assertions.assertEquals("high1", poll.colName);
        Assertions.assertEquals(10, poll.catalogId);
        Assertions.assertEquals(20, poll.dbId);
        Assertions.assertEquals(30, poll.tblId);
        Assertions.assertEquals(0, analysisManager.highPriorityColumns.size());

        for (int i = 0; i < AnalysisManager.COLUMN_QUEUE_SIZE - 2; i++) {
            QueryColumn pol2 = analysisManager.midPriorityColumns.poll();
            Assertions.assertEquals("placeholder", pol2.colName);
            Assertions.assertEquals(1, pol2.catalogId);
            Assertions.assertEquals(2, pol2.dbId);
            Assertions.assertEquals(3, pol2.tblId);
        }
        QueryColumn pol2 = analysisManager.midPriorityColumns.poll();
        Assertions.assertEquals("mid1", pol2.colName);
        Assertions.assertEquals(100, pol2.catalogId);
        Assertions.assertEquals(200, pol2.dbId);
        Assertions.assertEquals(300, pol2.tblId);

        pol2 = analysisManager.midPriorityColumns.poll();
        Assertions.assertEquals("mid2", pol2.colName);
        Assertions.assertEquals(101, pol2.catalogId);
        Assertions.assertEquals(201, pol2.dbId);
        Assertions.assertEquals(301, pol2.tblId);
        Assertions.assertEquals(0, analysisManager.midPriorityColumns.size());
    }

    @Test
    public void testAsyncDropStats() throws InterruptedException {
        AtomicInteger count = new AtomicInteger(0);
        AnalysisManager analysisManager = Mockito.spy(new AnalysisManager());
        Mockito.doAnswer(invocation -> {
            try {
                Thread.sleep(1000);
                count.incrementAndGet();
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
            return null;
        }).when(analysisManager).invalidateLocalStats(
                Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                Mockito.any(), Mockito.any(), Mockito.any());
        for (int i = 0; i < 20; i++) {
            System.out.println("Submit " + i);
            analysisManager.submitAsyncDropStatsTask(0, 0, 0, null, false);
        }
        Thread.sleep(10000);
        System.out.println(count.get());
        Assertions.assertTrue(count.get() > 0);
        Assertions.assertTrue(count.get() <= 20);
    }

    private AnalyzeTableCommand mockAnalyzeCommand(AnalysisMethod analysisMethod, ScheduleType scheduleType,
            boolean hasCollectHotValue, boolean collectHotValue) {
        AnalyzeTableCommand command = Mockito.mock(AnalyzeTableCommand.class);
        TableIf table = Mockito.mock(TableIf.class);
        Map<String, String> properties = new HashMap<>();
        if (hasCollectHotValue) {
            properties.put(AnalyzeProperties.PROPERTY_COLLECT_HOT_VALUE, String.valueOf(collectHotValue));
        }
        AnalyzeProperties analyzeProperties = new AnalyzeProperties(properties);
        Mockito.when(table.getId()).thenReturn(30001L);
        Mockito.when(command.getTable()).thenReturn(table);
        Mockito.when(command.getColumnNames()).thenReturn(Collections.emptySet());
        Mockito.when(command.isPartitionOnly()).thenReturn(false);
        Mockito.when(command.isSamplingPartition()).thenReturn(false);
        Mockito.when(command.isStarPartition()).thenReturn(false);
        Mockito.when(command.getPartitionCount()).thenReturn(0L);
        Mockito.when(command.getSamplePercent()).thenReturn(0);
        Mockito.when(command.getSampleRows()).thenReturn(100);
        Mockito.when(command.getAnalysisType()).thenReturn(AnalysisType.FUNDAMENTALS);
        Mockito.when(command.getAnalysisMethod()).thenReturn(analysisMethod);
        Mockito.when(command.getScheduleType()).thenReturn(scheduleType);
        Mockito.when(command.getCron()).thenReturn(null);
        Mockito.when(command.getCatalogId()).thenReturn(10001L);
        Mockito.when(command.getDbId()).thenReturn(20001L);
        Mockito.when(command.getPartitionNames()).thenReturn(Collections.emptySet());
        Mockito.when(command.forceFull()).thenReturn(false);
        Mockito.when(command.usingSqlForExternalTable()).thenReturn(false);
        Mockito.when(command.getAnalyzeProperties()).thenReturn(analyzeProperties);
        return command;
    }

    // A table of the given database which reports one replica for the rows a load reports.
    private OlapTable mockOlapTableInReplica(long tableId, String name, Database db) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getId()).thenReturn(tableId);
        Mockito.when(table.getBaseIndexId()).thenReturn(10001L);
        Mockito.when(table.getIndexIdList()).thenReturn(ImmutableList.of(10001L));
        Mockito.when(table.getName()).thenReturn(name);
        Mockito.when(table.getDatabase()).thenReturn(db);
        TableProperty tableProperty = Mockito.mock(TableProperty.class);
        ReplicaAllocation replicaAllocation = Mockito.mock(ReplicaAllocation.class);
        Mockito.when(tableProperty.getReplicaAllocation()).thenReturn(replicaAllocation);
        Mockito.when(replicaAllocation.getTotalReplicaNum()).thenReturn((short) 1);
        Mockito.when(table.getTableProperty()).thenReturn(tableProperty);
        db.registerTable(table);
        return table;
    }

    @Test
    public void testChangelogRowCountUpdatedByLoadsAndPartitionLifecycle() throws Exception {
        AnalysisManager manager = new AnalysisManager();
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20001L, "test_changelog_tablet_rows");
        catalog.unprotectCreateDb(db);
        PartitionInfo partitionInfo = Mockito.mock(PartitionInfo.class);
        OlapTable table = Mockito.spy(new OlapTable(30001L, "t_changelog", ImmutableList.of(),
                KeysType.DUP_KEYS, partitionInfo, null));
        table.setBaseIndexId(10001L);
        Mockito.doReturn(db).when(table).getDatabase();
        TableProperty tableProperty = Mockito.mock(TableProperty.class);
        Mockito.doReturn(tableProperty).when(table).getTableProperty();
        Mockito.when(tableProperty.getReplicaAllocation()).thenReturn(new ReplicaAllocation((short) 3));
        db.registerTable(table);
        long changelogIndexId = 10002L;
        MaterializedIndexMeta changelogMeta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(changelogMeta.getIndexId()).thenReturn(changelogIndexId);
        Mockito.doReturn(true).when(table).hasChangelog();
        Mockito.doReturn(changelogMeta).when(table).getChangelogIndexMeta();
        Mockito.when(partitionInfo.getReplicaAllocation(10L)).thenReturn(new ReplicaAllocation((short) 1));
        Mockito.when(partitionInfo.getReplicaAllocation(20L)).thenReturn(new ReplicaAllocation((short) 3));
        MaterializedIndex baseOne = Mockito.spy(new MaterializedIndex(
                table.getBaseIndexId(), MaterializedIndex.IndexState.NORMAL));
        MaterializedIndex baseThree = Mockito.spy(new MaterializedIndex(
                table.getBaseIndexId(), MaterializedIndex.IndexState.NORMAL));
        baseThree.appendTablets(ImmutableList.of(new LocalTablet(1L)));
        Partition partitionOne = new Partition(10L, "p_one", baseOne, null);
        Partition partitionThree = new Partition(20L, "p_three", baseThree, null);
        partitionOne.updateVisibleVersionAndTime(2L, 100L);
        partitionThree.updateVisibleVersionAndTime(2L, 200L);
        MaterializedIndex indexOne = new MaterializedIndex(changelogIndexId, MaterializedIndex.IndexState.NORMAL);
        MaterializedIndex indexThree = new MaterializedIndex(changelogIndexId, MaterializedIndex.IndexState.NORMAL);
        indexOne.setIsChangelog(true);
        indexOne.appendTablets(ImmutableList.of(new LocalTablet(2L)));
        indexThree.setIsChangelog(true);
        indexThree.appendTablets(ImmutableList.of(new LocalTablet(3L)));
        indexThree.setRowCount(100);
        partitionOne.createRollupIndex(indexOne);
        partitionThree.createRollupIndex(indexThree);
        table.addPartition(partitionOne);
        table.addPartition(partitionThree);

        TabletInvertedIndex invertedIndex = new LocalTabletInvertedIndex();
        invertedIndex.addTablet(1L, new TabletMeta(db.getId(), table.getId(), 20L,
                table.getBaseIndexId(), 0, TStorageMedium.HDD, false));
        invertedIndex.addTablet(2L, new TabletMeta(db.getId(), table.getId(), 10L,
                changelogIndexId, 0, TStorageMedium.HDD, true));
        invertedIndex.addTablet(3L, new TabletMeta(db.getId(), table.getId(), 20L,
                changelogIndexId, 0, TStorageMedium.HDD, true));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getTabletInvertedIndex()).thenReturn(invertedIndex);
        Map<Long, Map<Long, Long>> tabletRecords = ImmutableMap.of(table.getId(),
                ImmutableMap.of(1L, 12L, 2L, 9L, 3L, 18L));
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            try (MockedStatic<StatisticsUtil> suStatic = Mockito.mockStatic(StatisticsUtil.class)) {
                suStatic.when(StatisticsUtil::enablePartitionAnalyze).thenReturn(true);
                manager.replayUpdateRowsRecord(new UpdateRowsEvent(tabletRecords, db.getId()));
            }
            TableStatsMeta record = manager.findTableStatsStatus(table.getId());
            Assertions.assertEquals(4, record.updatedRows.get());
            Assertions.assertEquals(ImmutableMap.of(20L, 4L), record.partitionUpdateRows);
            // The loaded base tablet is in the newest partition. Once it is matched, changelog
            // IDs must not keep the pending map nonempty and probe the older partition.
            Mockito.verify(baseThree).getTablet(1L);
            Mockito.verify(baseOne, Mockito.never()).getTablet(Mockito.anyLong());
            Assertions.assertEquals(ImmutableMap.of(1L, 12L, 2L, 9L, 3L, 18L), tabletRecords.get(table.getId()));
            Assertions.assertEquals(9, indexOne.getRowCount());
            Assertions.assertEquals(106, indexThree.getRowCount());
            Assertions.assertEquals(9, table.getRowCountForPartitionIndex(10L, changelogIndexId, false));
            Assertions.assertEquals(106, table.getRowCountForPartitionIndex(20L, changelogIndexId, false));
            Assertions.assertEquals(115, table.getRowCountForIndex(changelogIndexId, false));
            Assertions.assertFalse(indexOne.getRowCountReported());
            Assertions.assertFalse(indexThree.getRowCountReported());

            // No loaded row (or fewer replica rows than the partition allocation) conveys no
            // information about the retained stock and must leave an unknown baseline untouched.
            indexOne.setRowCount(-1);
            indexThree.setRowCount(-1);
            manager.replayUpdateRowsRecord(new UpdateRowsEvent(ImmutableMap.of(table.getId(),
                    ImmutableMap.of(2L, 0L, 3L, 2L)), db.getId()));
            Assertions.assertEquals(-1, indexOne.getRowCount());
            Assertions.assertEquals(-1, indexThree.getRowCount());
            indexOne.setRowCount(9);
            indexThree.setRowCount(106);


            // A late transaction report can still contain a force-dropped changelog tablet.
            invertedIndex.deleteTablet(2L);
            manager.replayUpdateRowsRecord(new UpdateRowsEvent(tabletRecords, db.getId()));
            Assertions.assertEquals(8, record.updatedRows.get());
            Assertions.assertEquals(9, indexOne.getRowCount());
            Assertions.assertEquals(112, indexThree.getRowCount());

            // DROP STATS/recreation does not erase the changelog row-count baseline.
            manager.removeTableStats(table.getId());
            manager.replayUpdateTableStatsStatus(new TableStatsMeta(table));
            record = manager.findTableStatsStatus(table.getId());
            Assertions.assertEquals(121, table.getRowCountForIndex(changelogIndexId, false));

            // Periodic tablet statistics replace the estimate after TTL removes rowsets.
            indexThree.setRowCount(5);
            Assertions.assertEquals(5, table.getRowCountForPartitionIndex(20L, changelogIndexId, false));
            manager.replayUpdateRowsRecord(new UpdateRowsEvent(tabletRecords, db.getId()));
            Assertions.assertEquals(4, record.updatedRows.get());
            Assertions.assertEquals(11, table.getRowCountForPartitionIndex(20L, changelogIndexId, false));

            // Tablet identity protects replacements even when partition and index IDs stay the same.
            indexThree.clearTabletsForRestore();
            indexThree.appendTablets(ImmutableList.of(new LocalTablet(4L)));
            manager.replayUpdateRowsRecord(new UpdateRowsEvent(ImmutableMap.of(table.getId(),
                    ImmutableMap.of(3L, 18L)), db.getId()));
            Assertions.assertEquals(-1, indexThree.getRowCount());
            Assertions.assertEquals(4, record.updatedRows.get());


            // A partial TRUNCATE replaces just this partition and its changelog index. Old
            // reports must not repopulate it, even while the old tablet metadata still exists.
            Partition replacement = new Partition(30L, "p_three", new MaterializedIndex(
                    table.getBaseIndexId(), MaterializedIndex.IndexState.NORMAL), null);
            replacement.createRollupIndex(new MaterializedIndex(changelogIndexId, MaterializedIndex.IndexState.NORMAL));
            table.replacePartition(replacement, new RecyclePartitionParam());
            manager.replayUpdateRowsRecord(new UpdateRowsEvent(tabletRecords, db.getId()));
            Assertions.assertEquals(4, record.updatedRows.get());
            Assertions.assertEquals(0, table.getRowCountForPartitionIndex(30L, changelogIndexId, false));
            Assertions.assertEquals(9, table.getRowCountForIndex(changelogIndexId, false));
            Assertions.assertEquals(9, indexOne.getRowCount());
        }
    }

    /**
     * A load recreates the statistics record of a table whose record was removed, e.g. by TRUNCATE TABLE, and
     * accumulates the loaded rows into it. The record is created on the transaction visibility of the load,
     * which the master applies in {@code DatabaseTransactionMgr.updateCatalogAfterVisible} and a follower
     * applies while it replays the transaction state, so the row count is reported on every frontend without
     * an edit log entry of its own.
     */
    @Test
    public void testLoadCreatesTheStatisticsRecordOfATableWithoutOne() throws Exception {
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20001L, "test_load_creates_stats");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30001L, "t_load", db);

        Map<Long, Map<Long, Long>> tabletRecords = Maps.newHashMap();
        tabletRecords.put(30001L, ImmutableMap.of(1L, 3L, 2L, 2L));

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            // What the master does when the loading transaction becomes visible.
            manager.updateUpdatedRows(tabletRecords, db.getId(), 0L);

            // The record exists with the rows of the load, and the planner reads them as the row count of the
            // table while the backends have not reported the new tablets yet.
            TableStatsMeta record = manager.findTableStatsStatus(30001L);
            Assertions.assertNotNull(record);
            Assertions.assertEquals(5, record.updatedRows.get());
            Assertions.assertEquals(5, record.getRowCountWithDeltaRows(table, 10001L));
            Assertions.assertTrue(record.isColumnsStatsEmpty());

            // A record which exists is accumulated, not replaced.
            manager.updateUpdatedRows(tabletRecords, db.getId(), 0L);
            Assertions.assertSame(record, manager.findTableStatsStatus(30001L));
            Assertions.assertEquals(10, record.updatedRows.get());
        }
    }

    @Test
    public void testReplayOfALoadCreatesTheSameStatisticsRecord() throws Exception {
        // A follower applies the row counts of a load while it replays the transaction state, through the very
        // same method. A table whose record the truncation removed gets the same record there.
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20001L, "test_load_replay_creates_stats");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30002L, "t_replay", db);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Map<Long, Map<Long, Long>> tabletRecords = Maps.newHashMap();
            tabletRecords.put(30002L, ImmutableMap.of(1L, 4L));
            manager.replayUpdateRowsRecord(new UpdateRowsEvent(tabletRecords, db.getId()));
        }

        TableStatsMeta record = manager.findTableStatsStatus(30002L);
        Assertions.assertNotNull(record);
        Assertions.assertEquals(4, record.updatedRows.get());
        Assertions.assertEquals(4, record.getRowCountWithDeltaRows(table, 10001L));
    }

    @Test
    public void testLoadDoesNotTouchTheCollectedRowCountOfAnExistingRecord() throws Exception {
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20001L, "test_load_keeps_stats");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30003L, "t_keeps", db);

        // The record an analysis left: 100 collected rows, no delta.
        TableStatsMeta analyzed = new TableStatsMeta(table);
        analyzed.addIndexRowForTest(10001L, 100);
        analyzed.rowCount = 100;
        analyzed.updatedRows.set(100);
        analyzed.setUpdatedRowsBaseForTest(100);
        manager.replayUpdateTableStatsStatus(analyzed);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Map<Long, Map<Long, Long>> tabletRecords = Maps.newHashMap();
            tabletRecords.put(30003L, ImmutableMap.of(1L, 7L));
            manager.updateUpdatedRows(tabletRecords, db.getId(), 0L);
        }

        TableStatsMeta record = manager.findTableStatsStatus(30003L);
        Assertions.assertSame(analyzed, record);
        Assertions.assertEquals(100, record.getRowCount(10001L));
        Assertions.assertEquals(107, record.updatedRows.get());
        Assertions.assertEquals(107, record.getRowCountWithDeltaRows(table, 10001L));
    }

    @Test
    public void testALoadWhichReportsRowsByTableIdCreatesTheRecordAsWell() throws Exception {
        // A cloud commit reports the rows of a transaction by table id instead of by tablet, and journals the
        // event, so the follower replays it through this branch as well.
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20001L, "test_load_by_table_id");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30004L, "t_by_table", db);

        Map<Long, Long> records = Maps.newHashMap();
        records.put(30004L, 6L);
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            manager.replayUpdateRowsRecord(new UpdateRowsEvent(db.getId(), records));
        }

        TableStatsMeta record = manager.findTableStatsStatus(30004L);
        Assertions.assertNotNull(record);
        Assertions.assertEquals(6, record.updatedRows.get());
        Assertions.assertEquals(6, record.getRowCountWithDeltaRows(table, 10001L));
    }

    @Test
    public void testLoadOfAnUnresolvableTableDoesNotCreateARecord() throws Exception {
        AnalysisManager manager = Mockito.spy(new AnalysisManager());
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20001L, "test_load_missing_table");
        catalog.unprotectCreateDb(db);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Map<Long, Map<Long, Long>> tabletRecords = Maps.newHashMap();
            tabletRecords.put(39999L, ImmutableMap.of(1L, 1L));
            manager.updateUpdatedRows(tabletRecords, db.getId(), 0L);
        }
        Assertions.assertNull(manager.findTableStatsStatus(39999L));
    }

    private OlapTable mockOlapTableForRemoval(long tableId, String name, Database db, List<String> calls) {
        OlapTable table = mockOlapTableInReplica(tableId, name, db);
        // The lock is not taken by the mock, record the calls instead: the deletion has to be journaled
        // between them.
        Mockito.doAnswer(invocation -> {
            calls.add("writeLock");
            return null;
        }).when(table).writeLock();
        Mockito.doAnswer(invocation -> {
            calls.add("writeUnlock");
            return null;
        }).when(table).writeUnlock();
        return table;
    }

    /**
     * The record of a table which has none is recreated by the load that makes a transaction visible, in
     * {@code DatabaseTransactionMgr.updateCatalogAfterVisible}, which runs under the table write lock until it
     * returns. A deletion which is applied between the journaling of that transaction and the recreation is
     * replayed after the creation on every follower while the master applied it before the creation, so the
     * master would keep a record which no follower has. The deletion is therefore applied and journaled under
     * the same lock, and the journal entry is written before the lock is released.
     */
    @Test
    public void testRemoveTableStatsAndLogHoldsTheTableLock() {
        AnalysisManager manager = new AnalysisManager();
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20001L, "test_remove_table_stats_lock");
        catalog.unprotectCreateDb(db);
        List<String> calls = new ArrayList<>();
        OlapTable table = mockOlapTableForRemoval(30005L, "t_remove_stats", db, calls);
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.doAnswer(invocation -> {
                calls.add("logDeleteTableStats");
                // The record is already removed, and the lock is still held.
                Assertions.assertNull(manager.findTableStatsStatus(30005L));
                return null;
            }).when(editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));

            manager.replayUpdateTableStatsStatus(new TableStatsMeta(table));
            manager.removeTableStatsAndLog(table);

            Assertions.assertEquals(ImmutableList.of("writeLock", "logDeleteTableStats", "writeUnlock"), calls);
            Assertions.assertNull(manager.findTableStatsStatus(30005L));
        }
    }

    @Test
    public void testRemoveTableStatsAndLogDoesNotLockANonOlapTable() {
        AnalysisManager manager = new AnalysisManager();
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getEditLog()).thenReturn(editLog);

            TableIf table = Mockito.mock(TableIf.class);
            Mockito.when(table.getId()).thenReturn(30006L);

            manager.removeTableStatsAndLog(table);

            // A load only recreates the record of an OLAP table, there is no creation to be ordered with.
            Mockito.verify(table, Mockito.never()).writeLock();
            Mockito.verify(editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        }
    }
    // A record whose serialization waits, so that a test can publish another record while the image of the
    // statistics map is written. The latches are transient: they are not part of the image.
    private static class BlockingTableStatsMeta extends TableStatsMeta {
        private final transient CountDownLatch imageWriting = new CountDownLatch(1);
        private final transient CountDownLatch resumeImage = new CountDownLatch(1);

        @Override
        public void write(DataOutput out) throws IOException {
            imageWriting.countDown();
            try {
                resumeImage.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            super.write(out);
        }
    }

    /**
     * The image writes the number of records of the statistics map and then the records, and the reader trusts
     * that number. A record which a load publishes while the image is written, for instance from the commit
     * report of a cloud backend, must therefore not be inserted between the two: it would be written although
     * the declared number excludes it, and the reader would take the extra record as the header of the next
     * module of the image.
     */
    @Test
    public void testRecordInsertedWhileTheImageIsWrittenWaitsForTheStatsMap() throws Exception {
        AnalysisManager manager = new AnalysisManager();
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20002L, "test_stats_map_lock");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30008L, "t_stats_map_lock", db);
        BlockingTableStatsMeta record = new BlockingTableStatsMeta();
        manager.replayUpdateTableStatsStatus(record);

        ByteArrayOutputStream image = new ByteArrayOutputStream();
        Thread dump = new Thread(() -> {
            try {
                manager.write(new DataOutputStream(image));
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        });
        dump.start();
        Assertions.assertTrue(record.imageWriting.await(30, TimeUnit.SECONDS), "the image is not being written");

        // The load of another table publishes its record from its own thread, exactly like the commit report
        // of a cloud backend, which takes no table lock.
        CountDownLatch loadReady = new CountDownLatch(1);
        CountDownLatch insertNow = new CountDownLatch(1);
        CountDownLatch inserted = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread load = new Thread(() -> {
            try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
                envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                loadReady.countDown();
                insertNow.await();
                manager.replayUpdateRowsRecord(new UpdateRowsEvent(db.getId(),
                        ImmutableMap.of(table.getId(), 1L)));
                inserted.countDown();
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        load.start();
        Assertions.assertTrue(loadReady.await(30, TimeUnit.SECONDS), "the load is not ready");
        insertNow.countDown();
        // The insertion has to wait for the monitor which the image holds, otherwise the record can be written
        // although the number of records was already written.
        boolean insertedWhileWriting = inserted.await(500, TimeUnit.MILLISECONDS);

        record.resumeImage.countDown();
        dump.join(30000);
        load.join(30000);

        Assertions.assertFalse(insertedWhileWriting, "the record was inserted while the image was written");
        Assertions.assertNull(failure.get());
        Assertions.assertFalse(dump.isAlive(), "the image was not written");
        Assertions.assertFalse(load.isAlive());

        DataInputStream in = new DataInputStream(new ByteArrayInputStream(image.toByteArray()));
        AnalysisManager loaded = AnalysisManager.readFields(in);
        // The reader consumes exactly the records which the image declares.
        Assertions.assertEquals(0, in.available(), "the image contains more records than it declares");
        Assertions.assertNotNull(loaded.findTableStatsStatus(0L));
        Assertions.assertNull(loaded.findTableStatsStatus(table.getId()),
                "the record which was created after the image was written is in the image");
    }
    /**
     * A cloud load reports the rows of its transaction from the backend, and the report applies them and
     * journals them afterwards. A whole table DROP STATS removes the record and journals the deletion, so
     * without a common lock the deletion can be applied between the application of the report and its journal
     * entry: a follower then replays "remove, then add" and keeps a record which the master no longer has.
     */
    @Test
    public void testCloudRowUpdateIsSerializedWithTheTableLock() throws Exception {
        AnalysisManager manager = new AnalysisManager();
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20003L, "test_cloud_row_update_lock");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30009L, "t_cloud_row_update", db);
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
        Mockito.when(table.tryWriteLockIfExist(Mockito.anyLong(), Mockito.any(TimeUnit.class)))
                .thenAnswer(invocation -> lock.writeLock().tryLock(invocation.getArgument(0),
                        invocation.getArgument(1)));
        Mockito.doAnswer(invocation -> {
            lock.writeLock().unlock();
            return null;
        }).when(table).writeUnlock();

        CountDownLatch reportReady = new CountDownLatch(1);
        CountDownLatch reported = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread report = new Thread(() -> {
            try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
                envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
                envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                Mockito.when(env.getEditLog()).thenReturn(editLog);
                Mockito.when(env.isMaster()).thenReturn(true);
                reportReady.countDown();
                manager.updateUpdatedRows(ImmutableMap.of(table.getId(), 5L), db.getId());
                reported.countDown();
            } catch (Throwable t) {
                failure.set(t);
            }
        });

        // The deletion holds the table write lock while it removes the record and journals it.
        lock.writeLock().lock();
        report.start();
        Assertions.assertTrue(reportReady.await(30, TimeUnit.SECONDS), "the report is not ready");
        boolean appliedWhileTheDeletionRan = reported.await(500, TimeUnit.MILLISECONDS);
        lock.writeLock().unlock();
        report.join(30000);

        Assertions.assertFalse(appliedWhileTheDeletionRan, "the report was applied while the table was locked");
        Assertions.assertNull(failure.get());
        Assertions.assertFalse(report.isAlive());
        Mockito.verify(env, Mockito.atLeast(1)).isMaster();
        TableStatsMeta record = manager.findTableStatsStatus(table.getId());
        Assertions.assertNotNull(record);
        Assertions.assertEquals(5, record.updatedRows.get());
        Mockito.verify(editLog, Mockito.times(1)).logUpdateRowsRecord(Mockito.any(UpdateRowsEvent.class));
    }
    /**
     * A cloud stream load queues the report of the rows it loaded and can return before the frontend received
     * it. A whole table TRUNCATE replaces the partitions and keeps the table id, so a report which arrives
     * afterwards counts the rows the truncation removed: they must neither be applied to the record which the
     * next load recreates nor be journaled.
     */
    @Test
    public void testReportOfAPartitionRemovedByTruncateIsNotApplied() throws Exception {
        AnalysisManager manager = new AnalysisManager();
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20004L, "test_stale_cloud_report");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30010L, "t_stale_report", db);
        long replacedPartitionId = 40001L;
        long partitionId = 40002L;
        Mockito.when(table.getPartition(partitionId)).thenReturn(Mockito.mock(Partition.class));
        Mockito.when(table.tryWriteLockIfExist(Mockito.anyLong(), Mockito.any(TimeUnit.class))).thenReturn(true);
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(env.isMaster()).thenReturn(true);

            // The report of the 100 rows which the truncation removed arrives after the replacement partitions
            // were created.
            manager.updateUpdatedRows(ImmutableMap.of(table.getId(), 100L), db.getId(),
                    ImmutableMap.of(table.getId(), ImmutableList.of(replacedPartitionId)));
            Assertions.assertNull(manager.findTableStatsStatus(table.getId()));
            Mockito.verify(editLog, Mockito.never()).logUpdateRowsRecord(Mockito.any(UpdateRowsEvent.class));

            // The 3 rows which the next load reports belong to the current partition and recreate the record.
            manager.updateUpdatedRows(ImmutableMap.of(table.getId(), 3L), db.getId(),
                    ImmutableMap.of(table.getId(), ImmutableList.of(partitionId)));
            TableStatsMeta record = manager.findTableStatsStatus(table.getId());
            Assertions.assertNotNull(record);
            Assertions.assertEquals(3, record.updatedRows.get());
            Mockito.verify(editLog).logUpdateRowsRecord(Mockito.any(UpdateRowsEvent.class));
        }
    }

    @Test
    public void testPartialTruncateSubtractsRemovedRows() throws Exception {
        AnalysisManager manager = new AnalysisManager();
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20005L, "test_partial_truncate_removed_rows");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30011L, "t_partial_truncate", db);

        TableStatsMeta record = new TableStatsMeta(table);
        record.updatedRows.set(4);
        manager.replayUpdateTableStatsStatus(record);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            manager.updateUpdatedRows(ImmutableMap.of(40001L, 2L), db.getId(), table.getId(), 0L);
            Assertions.assertEquals(2, record.updatedRows.get());
            Assertions.assertEquals(2, record.getRowCountWithDeltaRows(table, 10001L));

            manager.replayUpdateRowsRecord(new UpdateRowsEvent(db.getId(), ImmutableMap.of(table.getId(), 1L)));
            Assertions.assertEquals(3, record.updatedRows.get());
            Assertions.assertEquals(3, record.getRowCountWithDeltaRows(table, 10001L));

            manager.updateUpdatedRows(ImmutableMap.of(40002L, 5L), db.getId(), 39999L, 0L);
            Assertions.assertNull(manager.findTableStatsStatus(39999L));
        }
    }

    @Test
    public void testDroppedRowsSubtractFromDelta() throws Exception {
        AnalysisManager manager = new AnalysisManager();
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20006L, "test_dropped_rows");
        catalog.unprotectCreateDb(db);
        OlapTable table = mockOlapTableInReplica(30012L, "t_dropped_rows", db);

        TableStatsMeta record = new TableStatsMeta(table);
        record.updatedRows.set(4);
        manager.replayUpdateTableStatsStatus(record);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            manager.updateRemovedRows(table.getId(), 2);
            Assertions.assertEquals(2, record.updatedRows.get());
            Assertions.assertEquals(2, record.getRowCountWithDeltaRows(table, 10001L));

            manager.updateRemovedRows(table.getId(), 0);
            Assertions.assertEquals(2, record.updatedRows.get());

            manager.updateRemovedRows(39998L, 5);
            Assertions.assertNull(manager.findTableStatsStatus(39998L));
        }
    }

    @Test
    public void testReportOfRemovedPartitionsIsRecognized() {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getPartition(1L)).thenReturn(Mockito.mock(Partition.class));

        Assertions.assertTrue(AnalysisManager.reportCountsCurrentPartitions(table, ImmutableList.of()));
        Assertions.assertTrue(AnalysisManager.reportCountsCurrentPartitions(table, ImmutableList.of(1L)));
        Assertions.assertFalse(AnalysisManager.reportCountsCurrentPartitions(table, ImmutableList.of(2L)));
        // A report which counts rows of a removed partition is stale as a whole.
        Assertions.assertFalse(AnalysisManager.reportCountsCurrentPartitions(table, ImmutableList.of(1L, 2L)));
    }

    @Test
    public void failedFinalFlushStillReportsAsyncFailure() throws Exception {
        AnalysisManager manager = new AnalysisManager();
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            EditLog log = Mockito.mock(EditLog.class);
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getAnalysisManager()).thenReturn(manager);
            Mockito.when(env.getEditLog()).thenReturn(log);
            AnalysisInfo job = new AnalysisInfoBuilder().setJobId(1).setState(AnalysisState.RUNNING)
                    .setAnalysisType(AnalysisType.FUNDAMENTALS).setScheduleType(ScheduleType.ONCE)
                    .setJobType(JobType.SYSTEM).build();
            BaseAnalysisTask task = Mockito.mock(ExternalAnalysisTask.class);
            task.info = new AnalysisInfoBuilder(job).setTaskId(2).setJobColumns(new HashSet<>()).build();
            manager.constructJob(job, List.of(task));
            manager.replayCreateAnalysisJob(job);
            manager.analysisJobIdToTaskMap.put(job.jobId, Map.of(2L, task));
            job.recordCollectionTime("k", "2025-01-01 00:00:00", ZoneOffset.UTC, 7);
            task.job = Mockito.spy(task.job);
            Mockito.doThrow(new RuntimeException("final insert failed")).when(task.job).flushBuffer();
            Mockito.doAnswer(invocation -> {
                task.job.appendBuf(task, List.of(Mockito.mock(ColStatsData.class)));
                return null;
            }).when(task).execute();

            new AnalysisTaskWrapper(Mockito.mock(AnalysisTaskExecutor.class), task).run();

            Assertions.assertEquals(AnalysisState.FAILED, task.info.state);
            Assertions.assertEquals(AnalysisState.FAILED, manager.findJobInfo(job.jobId).state);
            Assertions.assertTrue(job.message.contains("final insert failed"));
            Mockito.verify(log).logCreateAnalysisJob(job);
            Assertions.assertFalse(manager.analysisJobIdToTaskMap.containsKey(job.jobId));
            Assertions.assertNull(job.collectionTime("k"));
        }
    }

    @Test
    public void deregistrationReleasesOrphanedAsyncCollectionTimesOnly() {
        AnalysisManager manager = new AnalysisManager();
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getAnalysisManager()).thenReturn(manager);
            for (boolean async : List.of(true, false)) {
                AnalysisInfo job = new AnalysisInfoBuilder().setJobId(1).setState(AnalysisState.RUNNING)
                        .setAnalysisType(AnalysisType.FUNDAMENTALS).setJobType(JobType.SYSTEM).build();
                BaseAnalysisTask task = Mockito.mock(ExternalAnalysisTask.class);
                task.info = new AnalysisInfoBuilder(job).setTaskId(2).build();
                manager.constructJob(job, List.of(task));
                if (async) {
                    manager.replayCreateAnalysisJob(job);
                    manager.analysisJobIdToTaskMap.put(job.jobId, Map.of(2L, task));
                    manager.replayDeleteAnalysisJob(new AnalyzeDeletionLog(job.jobId));
                }
                job.recordCollectionTime("k", "2025-01-01 00:00:00", ZoneOffset.UTC, 7);
                Assertions.assertNotNull(job.collectionTime("k"));
                task.job.taskDoneWithoutData(task);
                job.recordCollectionTime("late", "2025-01-01 00:00:00", ZoneOffset.UTC, 7);
                Assertions.assertEquals(async, job.collectionTime("k") == null);
                Assertions.assertEquals(async, job.collectionTime("late") == null);
                Assertions.assertFalse(manager.analysisJobIdToTaskMap.containsKey(job.jobId));
            }
        }
    }
}
