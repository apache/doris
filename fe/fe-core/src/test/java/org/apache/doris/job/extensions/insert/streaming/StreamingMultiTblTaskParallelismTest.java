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

package org.apache.doris.job.extensions.insert.streaming;

import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.split.BinlogSplit;
import org.apache.doris.job.cdc.split.SnapshotSplit;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.manager.JobManager;
import org.apache.doris.job.offset.SourceOffsetProvider;
import org.apache.doris.job.offset.jdbc.JdbcOffset;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class StreamingMultiTblTaskParallelismTest {
    private final JobManager<?, ?> manager = new JobManager<>();
    private final Map<Long, StreamingInsertJob> jobs = Deencapsulation.getField(manager, "jobMap");
    private final Env env = Mockito.mock(Env.class);
    private final SystemInfoService system = Mockito.mock(SystemInfoService.class, Mockito.CALLS_REAL_METHODS);

    private MockedStatic<Env> mockEnv() {
        MockedStatic<Env> mock = Mockito.mockStatic(Env.class);
        mock.when(Env::getCurrentEnv).thenReturn(env);
        mock.when(Env::getCurrentSystemInfo).thenReturn(system);
        return mock;
    }

    private void setBackends(Backend... backends) {
        ImmutableMap.Builder<Long, Backend> nodes = ImmutableMap.builder();
        for (Backend backend : backends) {
            backend.setAlive(true);
            nodes.put(backend.getId(), backend);
        }
        Mockito.doReturn(nodes.build()).when(system).getAllClusterBackendsNoException();
        Mockito.when(env.getJobManager()).thenReturn(manager);
    }

    @Test
    void balanceSnapshotsByTaskCountAndKeepIncrementalBinding() throws Exception {
        Backend first = new Backend(1, "host1", 9050);
        Backend second = new Backend(2, "host2", 9050);
        try (MockedStatic<Env> ignored = mockEnv()) {
            setBackends(first);
            dispatchSnapshot(1, 8, 0);
            setBackends(second);
            dispatchSnapshot(2, 1, 0);
            dispatchSnapshot(3, 1, 0);

            setBackends(first, second);
            TestJob job = dispatchSnapshot(4, 1, 2);
            Assertions.assertEquals(1L, job.runningStreamTask.getRunningBackendId());
            Assertions.assertEquals(2L, job.getBoundBackendId());
            Assertions.assertEquals(0, job.bindingWrites);
        }
    }

    private TestJob dispatchSnapshot(long id, int splits, long binding) throws Exception {
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.isSnapshotPhase()).thenReturn(true);
        Mockito.when(provider.getNextOffset(Mockito.isNull(), Mockito.anyMap()))
                .thenReturn(new JdbcOffset(Collections.nCopies(splits, new SnapshotSplit())));
        StreamingMultiTblTask task = newTask(id, id, provider);
        TestJob job = register(task);
        Deencapsulation.setField(job, "boundBackendId", binding);
        task.before();
        return job;
    }

    private static class TestJob extends StreamingInsertJob {
        int bindingWrites;

        @Override
        public void logUpdateOperation() {
            bindingWrites++;
        }
    }

    private StreamingMultiTblTask newTask(long jobId, long taskId, SourceOffsetProvider provider) {
        return new StreamingMultiTblTask(jobId, taskId, DataSourceType.MYSQL, provider,
                Map.of(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "8"), "db", null, null, null);
    }

    private TestJob register(StreamingMultiTblTask task) {
        long id = task.getJobId();
        TestJob job = new TestJob();
        job.setJobId(id);
        job.setJobStatus(JobStatus.RUNNING);
        job.offsetProvider = task.getOffsetProvider();
        jobs.put(id, job);
        job.runningStreamTask = task;
        return job;
    }

    @Test
    void reuseBindingWithoutPolicySelectionThenPersistOnlyOnRebind() throws Exception {
        Backend first = new Backend(1, "a", 9050);
        Backend second = new Backend(2, "b", 9050);
        setBackends(first);
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.getNextOffset(Mockito.isNull(), Mockito.anyMap()))
                .thenReturn(new JdbcOffset(List.of(new BinlogSplit())));
        StreamingMultiTblTask initial = newTask(1, 1, provider);
        TestJob job = register(initial);
        try (MockedStatic<Env> ignored = mockEnv()) {
            initial.before();
            Assertions.assertEquals(1L, job.getBoundBackendId());
            setBackends(first, second);
            job.runningStreamTask = newTask(1, 2, provider);
            job.runningStreamTask.before();
            Assertions.assertEquals(1L, job.runningStreamTask.getRunningBackendId());
            Assertions.assertEquals(1, job.bindingWrites);
            Mockito.verify(system).selectBackendIdsByPolicy(Mockito.any(), Mockito.eq(-1));
            Mockito.verify(provider, Mockito.times(2)).setBoundBackendId(1L);

            first.setAlive(false);
            job.runningStreamTask = newTask(1, 3, provider);
            job.runningStreamTask.before();
            Assertions.assertEquals(2L, job.runningStreamTask.getRunningBackendId());
            Assertions.assertEquals(2L, job.getBoundBackendId());
            Assertions.assertEquals(2, job.bindingWrites);
            Mockito.verify(provider).setBoundBackendId(2L);
            second.setAlive(false);
            job.runningStreamTask = newTask(1, 4, provider);
            Assertions.assertThrows(JobException.class, job.runningStreamTask::before);
            Assertions.assertEquals(2, job.bindingWrites);
            Mockito.verify(provider, Mockito.times(3)).getNextOffset(Mockito.isNull(), Mockito.anyMap());
        }
    }

    @Test
    void useJobComputeGroupForSnapshotAndIncrementalTasks() throws Exception {
        CloudSystemInfoService cloud = Mockito.mock(CloudSystemInfoService.class);
        Backend active = new Backend(2, "b", 9050);
        active.setAlive(true);
        Mockito.when(cloud.getBackendsByClusterName("group")).thenReturn(List.of(active));
        Mockito.when(env.getJobManager()).thenReturn(manager);
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.isSnapshotPhase()).thenReturn(true, false);
        Mockito.when(provider.getNextOffset(Mockito.isNull(), Mockito.anyMap()))
                .thenReturn(new JdbcOffset(List.of(new SnapshotSplit())), new JdbcOffset(List.of(new BinlogSplit())));
        StreamingMultiTblTask task = newTask(1, 1, provider);
        TestJob job = register(task);
        Deencapsulation.setField(job, "cloudCluster", "group");
        Deencapsulation.setField(job, "boundBackendId", 1L);
        try (MockedStatic<Env> mock = mockEnv();
                MockedStatic<Config> config = Mockito.mockStatic(Config.class)) {
            config.when(Config::isCloudMode).thenReturn(true);
            mock.when(Env::getCurrentSystemInfo).thenReturn(cloud);
            task.before();
            Assertions.assertEquals(2L, task.getRunningBackendId());
            Assertions.assertEquals(1L, job.getBoundBackendId());
            Mockito.verify(cloud).getBackendsByClusterName("group");

            job.runningStreamTask = newTask(1, 2, provider);
            job.runningStreamTask.before();
            Assertions.assertEquals(2L, job.getBoundBackendId());

            job.runningStreamTask = newTask(1, 3, provider);
            job.runningStreamTask.before();
            Assertions.assertEquals(2L, job.runningStreamTask.getRunningBackendId());
            Assertions.assertEquals(1, job.bindingWrites);
            Mockito.verify(cloud, Mockito.never()).getBackendInCurrentCluster(Mockito.anyString(), Mockito.anyLong());
        }
    }

    @Test
    void skipBackendAssignmentForReplacedTask() throws Exception {
        setBackends(new Backend(1, "a", 9050));
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        StreamingMultiTblTask old = newTask(1, 1, provider);
        TestJob job = register(old);
        StreamingMultiTblTask current = newTask(1, 2, provider);
        job.runningStreamTask = current;
        try (MockedStatic<Env> ignored = mockEnv()) {
            old.before();
            Assertions.assertEquals(TaskStatus.CANCELED, old.getStatus());
            Assertions.assertEquals(0, job.bindingWrites);
            Mockito.verify(provider, Mockito.never()).getNextOffset(Mockito.isNull(), Mockito.anyMap());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void skipTaskReplacedDuringBackendLookup(boolean snapshot) throws Exception {
        setBackends(new Backend(1, "a", 9050));
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.isSnapshotPhase()).thenReturn(snapshot);
        StreamingMultiTblTask old = newTask(1, 1, provider);
        TestJob job = register(old);
        Mockito.doAnswer(call -> {
            job.runningStreamTask = newTask(1, 2, provider);
            return List.of(1L);
        }).when(system).selectBackendIdsByPolicy(Mockito.any(), Mockito.eq(-1));
        try (MockedStatic<Env> ignored = mockEnv()) {
            old.before();
        }
        Assertions.assertEquals(TaskStatus.CANCELED, old.getStatus());
        Assertions.assertEquals(0, old.getRunningBackendId());
        Assertions.assertEquals(0, job.bindingWrites);
        Mockito.verify(provider, Mockito.never()).getNextOffset(Mockito.isNull(), Mockito.anyMap());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void chooseBackendByPhaseWhenSnapshotAndBindingCountsDisagree(boolean snapshot) throws Exception {
        Backend first = new Backend(1, "a", 9050);
        Backend second = new Backend(2, "b", 9050);
        try (MockedStatic<Env> ignored = mockEnv()) {
            // An added-table snapshot runs on BE 1 while its incremental reader stays bound to BE 2.
            setBackends(first);
            dispatchSnapshot(1, 1, second.getId());
            setBackends(first, second);

            SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
            Mockito.when(provider.isSnapshotPhase()).thenReturn(snapshot);
            Mockito.when(provider.getNextOffset(Mockito.isNull(), Mockito.anyMap())).thenReturn(snapshot
                    ? new JdbcOffset(List.of(new SnapshotSplit())) : new JdbcOffset(List.of(new BinlogSplit())));
            StreamingMultiTblTask task = newTask(2, 2, provider);
            TestJob job = register(task);
            task.before();

            Assertions.assertEquals(snapshot ? second.getId() : first.getId(), task.getRunningBackendId());
            Assertions.assertEquals(snapshot ? 0L : first.getId(), job.getBoundBackendId());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void publishConcurrentAssignmentsBeforeFetchingOffsets(boolean snapshot) throws Exception {
        setBackends(new Backend(1, "a", 9050), new Backend(2, "b", 9050), new Backend(3, "c", 9050));
        int workers = 12;
        CyclicBarrier start = new CyclicBarrier(workers);
        CyclicBarrier assigned = new CyclicBarrier(workers);
        List<StreamingMultiTblTask> tasks = new ArrayList<>();
        for (int i = 1; i <= workers; i++) {
            SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
            Mockito.when(provider.isSnapshotPhase()).thenReturn(snapshot);
            StreamingMultiTblTask task = newTask(i, i, provider);
            register(task);
            tasks.add(task);
            Mockito.when(provider.getNextOffset(Mockito.isNull(), Mockito.anyMap())).thenAnswer(call -> {
                Assertions.assertTrue(task.getRunningBackendId() > 0);
                Assertions.assertEquals(snapshot, task.isSnapshotPhase());
                assigned.await(20, TimeUnit.SECONDS);
                return snapshot ? new JdbcOffset(Collections.nCopies(8, new SnapshotSplit()))
                        : new JdbcOffset(List.of(new BinlogSplit()));
            });
        }
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            List<Future<?>> results = new ArrayList<>();
            for (StreamingMultiTblTask task : tasks) {
                results.add(pool.submit(() -> {
                    try (MockedStatic<Env> ignored = mockEnv()) {
                        start.await(20, TimeUnit.SECONDS);
                        task.before();
                    }
                    return null;
                }));
            }
            for (Future<?> result : results) {
                result.get(45, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        Map<Long, Integer> distribution = new HashMap<>();
        for (StreamingMultiTblTask task : tasks) {
            distribution.merge(task.getRunningBackendId(), 1, Integer::sum);
            Assertions.assertEquals(snapshot ? 0 : task.getRunningBackendId(),
                    jobs.get(task.getJobId()).getBoundBackendId());
            Mockito.verify(task.getOffsetProvider()).getNextOffset(Mockito.isNull(), Mockito.anyMap());
        }
        Assertions.assertEquals(Map.of(1L, 4, 2L, 4, 3L, 4), distribution);
    }

    @Test
    void taskCapsAutomaticAndExplicitParallelismWithoutChangingJobProperties() throws Exception {
        int oldMax = Config.streaming_cdc_max_snapshot_parallelism;
        try {
            Config.streaming_cdc_max_snapshot_parallelism = 16;
            assertParallelism(0, null, 1);
            assertParallelism(1, null, 1);
            assertParallelism(2, null, 1);
            assertParallelism(3, null, 1);
            assertParallelism(4, null, 1);
            assertParallelism(7, null, 1);
            assertParallelism(8, null, 2);
            assertParallelism(16, null, 4);
            assertParallelism(32, null, 8);
            assertParallelism(64, null, 16);
            assertParallelism(8, "1", 1);
            assertParallelism(8, "4", 4);
            assertParallelism(8, "8", 8);
            assertParallelism(8, "10000", 16);
            assertParallelism(32, "10000", 16);
            assertParallelism(8, null, 2, DataSourceType.MYSQL, null);
            assertParallelism(8, null, 1, DataSourceType.MYSQL, "5400");
            assertParallelism(8, null, 2, DataSourceType.MYSQL, "5400-5403");
            assertParallelism(32, null, 4, DataSourceType.MYSQL, "5400-5403");
            assertParallelism(8, null, 1, DataSourceType.OCEANBASE, "5400");
            Config.streaming_cdc_max_snapshot_parallelism = 4;
            assertParallelism(8, null, 2);
            assertParallelism(32, null, 4);
            assertParallelism(8, "8", 4);
            Config.streaming_cdc_max_snapshot_parallelism = 32;
            assertParallelism(8, null, 2);
            assertParallelism(8, "32", 32, DataSourceType.MYSQL, null);
            Config.streaming_cdc_max_snapshot_parallelism = 1;
            assertParallelism(8, null, 1);
            assertParallelism(8, "10000", 1);
            Config.streaming_cdc_max_snapshot_parallelism = 0;
            assertParallelism(8, null, 1);
            assertParallelism(8, "8", 1);
        } finally {
            Config.streaming_cdc_max_snapshot_parallelism = oldMax;
        }
    }

    private void assertParallelism(int cpuCores, String requested, int expected) throws Exception {
        assertParallelism(cpuCores, requested, expected, DataSourceType.MYSQL, "5400-5415");
    }

    private void assertParallelism(int cpuCores, String requested, int expected,
            DataSourceType sourceType, String serverId) throws Exception {
        Backend backend = new Backend(7, "host7", 9050);
        backend.setCpuCores(cpuCores);
        setBackends(backend);
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.isSnapshotPhase()).thenReturn(true);
        Mockito.when(provider.getNextOffset(Mockito.isNull(), Mockito.anyMap()))
                .thenReturn(Mockito.mock(JdbcOffset.class));
        Map<String, String> properties = new HashMap<>();
        if (serverId != null) {
            properties.put(DataSourceConfigKeys.SERVER_ID, serverId);
        }
        if (requested != null) {
            properties.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, requested);
        }
        Map<String, String> original = new HashMap<>(properties);
        StreamingMultiTblTask task = new StreamingMultiTblTask(
                1L, 2L, sourceType, provider, properties, "db", null, null, null);
        register(task);
        try (MockedStatic<Env> ignored = mockEnv()) {
            task.before();
        }
        Assertions.assertEquals(7L, task.getRunningBackendId());
        Assertions.assertEquals(String.valueOf(expected),
                task.getSourceProperties().get(DataSourceConfigKeys.SNAPSHOT_PARALLELISM));
        Assertions.assertEquals(original, properties);
        Mockito.verify(provider).getNextOffset(Mockito.isNull(), Mockito.same(task.getSourceProperties()));
    }
}
