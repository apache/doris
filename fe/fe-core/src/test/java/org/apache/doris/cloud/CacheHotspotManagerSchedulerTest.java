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

package org.apache.doris.cloud;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.catalog.CloudTablet;
import org.apache.doris.cloud.catalog.CloudTabletRebalancer;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.system.Backend;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

public class CacheHotspotManagerSchedulerTest {
    private boolean originalRunningUnitTest;
    private int originalMaxActiveCloudWarmUpJob;
    private ThreadPoolExecutor executor;
    private CacheHotspotManager manager;

    @BeforeEach
    public void setUp() {
        originalRunningUnitTest = FeConstants.runningUnitTest;
        originalMaxActiveCloudWarmUpJob = Config.max_active_cloud_warm_up_job;
        FeConstants.runningUnitTest = false;
        Config.max_active_cloud_warm_up_job = 2;

        executor = Mockito.mock(ThreadPoolExecutor.class);
        Mockito.when(executor.getMaximumPoolSize()).thenReturn(2);
        manager = new CacheHotspotManager(Mockito.mock(CloudSystemInfoService.class), executor);
    }

    @AfterEach
    public void tearDown() {
        FeConstants.runningUnitTest = originalRunningUnitTest;
        Config.max_active_cloud_warm_up_job = originalMaxActiveCloudWarmUpJob;
    }

    @Test
    public void testClusterWarmUpSkipsDroppedTableAndHonorsCapacity() {
        CloudEnv env = Mockito.mock(CloudEnv.class);
        CloudSystemInfoService groups = Mockito.mock(CloudSystemInfoService.class);
        CloudTabletRebalancer rebalancer = Mockito.mock(CloudTabletRebalancer.class);
        Mockito.when(env.getCloudTabletRebalancer()).thenReturn(rebalancer);
        Mockito.when(groups.getBackendsByClusterName("dst")).thenReturn(List.of(new Backend(1L, "be", 9050)));
        Mockito.when(rebalancer.getSnapshotTabletsInPrimaryByBeId(1L)).thenReturn(Set.of(101L, 102L));

        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        Partition partition = Mockito.mock(Partition.class);
        MaterializedIndex index = Mockito.mock(MaterializedIndex.class);
        Mockito.when(catalog.getDbNullable("db1")).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(table.getPartition(20L)).thenReturn(partition);
        Mockito.when(partition.getIndex(200L)).thenReturn(index);
        Tablet first = Mockito.spy(new CloudTablet(101L));
        Mockito.doReturn(100L).when(first).getDataSize(true, false);
        Mockito.when(index.getTablets()).thenReturn(List.of(first, new CloudTablet(102L)));

        // The hotspot collector can still report a table dropped since the last snapshot.
        CacheHotspotManager scheduler = Mockito.spy(manager);
        Mockito.doReturn(100L).when(scheduler).getFileCacheCapacity("dst");
        Mockito.doReturn(List.of(List.of("1", "db1.dropped", "10", "100"),
                List.of("2", "db1.live", "20", "200"))).when(scheduler).getClusterTopNHotPartitions("src");
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            envStatic.when(Env::getCurrentSystemInfo).thenReturn(groups);
            envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Assertions.assertEquals(Map.of(1L, List.of(first)), scheduler.warmUpNewClusterByCluster("dst", "src"));
        }
    }

    @Test
    public void testNewOnceJobGetsFirstTurnAndJobsRotate() throws Exception {
        List<Long> runOrder = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(executor).execute(Mockito.any(Runnable.class));

        manager.addCloudWarmUpJob(mockJob(1L, false, 1L, runOrder));
        manager.addCloudWarmUpJob(mockJob(2L, false, 2L, runOrder));
        manager.addCloudWarmUpJob(mockJob(3L, false, 3L, runOrder));
        manager.addCloudWarmUpJob(mockJob(4L, true, 4L, runOrder));

        manager.runCloudWarmUpJob();
        manager.runCloudWarmUpJob();
        manager.runCloudWarmUpJob();
        manager.runCloudWarmUpJob();

        Assertions.assertEquals(Arrays.asList(4L, 1L, 2L, 3L, 4L, 1L, 2L, 3L), runOrder);
    }

    @Test
    public void testActiveJobIsNotSubmittedAgain() throws Exception {
        List<Runnable> submittedTasks = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            submittedTasks.add(invocation.getArgument(0));
            return null;
        }).when(executor).execute(Mockito.any(Runnable.class));

        CloudWarmUpJob job = mockJob(1L, true, 1L, new ArrayList<>());
        manager.addCloudWarmUpJob(job);

        manager.runCloudWarmUpJob();
        manager.runCloudWarmUpJob();
        Assertions.assertEquals(1, submittedTasks.size());

        submittedTasks.get(0).run();
        manager.runCloudWarmUpJob();
        Assertions.assertEquals(2, submittedTasks.size());
        submittedTasks.get(1).run();
        Mockito.verify(job, Mockito.times(2)).run();
    }

    @Test
    public void testRejectedJobIsRetried() throws Exception {
        AtomicInteger submitCount = new AtomicInteger();
        Mockito.doAnswer(invocation -> {
            if (submitCount.incrementAndGet() == 1) {
                throw new RejectedExecutionException("injected rejection");
            }
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(executor).execute(Mockito.any(Runnable.class));

        CloudWarmUpJob job = mockJob(1L, true, 1L, new ArrayList<>());
        manager.addCloudWarmUpJob(job);

        manager.runCloudWarmUpJob();
        Mockito.verify(job, Mockito.never()).run();
        manager.runCloudWarmUpJob();

        Assertions.assertEquals(2, submitCount.get());
        Mockito.verify(job, Mockito.times(1)).run();
    }

    @Test
    public void testThreadPoolSizeFollowsMutableConfig() {
        Config.max_active_cloud_warm_up_job = 3;
        Mockito.when(executor.getMaximumPoolSize()).thenReturn(1);

        manager.runCloudWarmUpJob();

        Mockito.verify(executor).setMaximumPoolSize(3);
    }

    private CloudWarmUpJob mockJob(long jobId, boolean once, long createTimeMs, List<Long> runOrder) {
        CloudWarmUpJob job = Mockito.mock(CloudWarmUpJob.class);
        Mockito.when(job.getJobId()).thenReturn(jobId);
        Mockito.when(job.isOnce()).thenReturn(once);
        Mockito.when(job.getCreateTimeMs()).thenReturn(createTimeMs);
        Mockito.when(job.shouldWait()).thenReturn(false);
        Mockito.when(job.isDone()).thenReturn(false);
        Mockito.doAnswer(invocation -> {
            runOrder.add(jobId);
            return null;
        }).when(job).run();
        return job;
    }
}
