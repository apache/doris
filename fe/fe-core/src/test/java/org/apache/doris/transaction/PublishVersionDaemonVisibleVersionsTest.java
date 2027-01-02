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

package org.apache.doris.transaction;

import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.UpdateVisibleVersionTask;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class PublishVersionDaemonVisibleVersionsTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testVisibleVersionsSurviveTwoFinishesBeforeSend(boolean overlap) throws Exception {
        PublishVersionDaemon daemon = newDaemonWithoutExecutors();
        GlobalTransactionMgrIface manager = Mockito.mock(GlobalTransactionMgrIface.class);
        CountDownLatch firstFilled = new CountDownLatch(1);
        CountDownLatch resumeFirst = new CountDownLatch(1);
        Mockito.doAnswer(invocation -> {
            long dbId = invocation.getArgument(0);
            Map<Long, Long> versions = invocation.getArgument(2);
            Map<Long, Set<Long>> partitions = invocation.getArgument(3);
            if (dbId == 1L) {
                versions.put(101L, 6L);
                partitions.put(10L, Sets.newHashSet(101L));
                firstFilled.countDown();
                if (overlap) {
                    Assertions.assertTrue(resumeFirst.await(30, TimeUnit.SECONDS));
                }
            } else {
                versions.put(202L, 4L);
                partitions.put(10L, Sets.newHashSet(202L));
                partitions.put(20L, Sets.newHashSet(202L));
            }
            return null;
        }).when(manager).finishTransaction(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyMap(), Mockito.anyMap());

        if (overlap) {
            // Pause the first database after filling its maps until the second has merged its updates.
            FutureTask<Void> first = new FutureTask<>(() -> finish(daemon, manager, 1L), null);
            new Thread(first).start();
            try {
                Assertions.assertTrue(firstFilled.await(30, TimeUnit.SECONDS));
                finish(daemon, manager, 2L);
            } finally {
                resumeFirst.countDown();
                first.get(30, TimeUnit.SECONDS);
            }
        } else {
            finish(daemon, manager, 1L);
            finish(daemon, manager, 2L);
        }

        Assertions.assertEquals(ImmutableMap.of(10L, ImmutableMap.of(101L, 6L, 202L, 4L),
                20L, ImmutableMap.of(202L, 4L)), sendAndCaptureVersions(daemon));
    }

    @ParameterizedTest
    @CsvSource({"6, 7", "7, 6"})
    public void testSendHighestPendingVersionPerPartition(long firstVersion, long secondVersion) {
        PublishVersionDaemon daemon = newDaemonWithoutExecutors();
        // A delayed publish worker can merge its older version after a synchronous finish.
        Deencapsulation.invoke(daemon, "addBackendVisibleVersions", ImmutableMap.of(101L, firstVersion),
                ImmutableMap.of(10L, Sets.newHashSet(101L)));
        Deencapsulation.invoke(daemon, "addBackendVisibleVersions", ImmutableMap.of(101L, secondVersion),
                ImmutableMap.of(20L, Sets.newHashSet(101L)));

        Assertions.assertEquals(ImmutableMap.of(10L, ImmutableMap.of(101L, 7L),
                20L, ImmutableMap.of(101L, 7L)), sendAndCaptureVersions(daemon));
    }

    private static Map<Long, Map<Long, Long>> sendAndCaptureVersions(PublishVersionDaemon daemon) {
        try (MockedStatic<AgentTaskExecutor> executor = Mockito.mockStatic(AgentTaskExecutor.class)) {
            Deencapsulation.invoke(daemon, "sendBackendVisibleVersion");
            ArgumentCaptor<AgentBatchTask> batch = ArgumentCaptor.forClass(AgentBatchTask.class);
            executor.verify(() -> AgentTaskExecutor.submit(batch.capture()));
            return batch.getValue().getAllTasks().stream()
                    .map(UpdateVisibleVersionTask.class::cast)
                    .collect(Collectors.toMap(UpdateVisibleVersionTask::getBackendId,
                            task -> task.toThrift().getPartitionVersion()));
        }
    }

    private static PublishVersionDaemon newDaemonWithoutExecutors() {
        // The constructor otherwise appends workers to a static list. This test drives the workers directly.
        int original = Config.publish_thread_pool_num;
        try {
            Config.publish_thread_pool_num = 0;
            return new PublishVersionDaemon();
        } finally {
            Config.publish_thread_pool_num = original;
        }
    }

    private static void finish(PublishVersionDaemon daemon, GlobalTransactionMgrIface manager, long dbId) {
        TransactionState state = Mockito.mock(TransactionState.class);
        Mockito.when(state.getDbId()).thenReturn(dbId);
        Mockito.when(state.getTransactionId()).thenReturn(1000L + dbId);
        Mockito.when(state.getTransactionStatus()).thenReturn(TransactionStatus.VISIBLE);
        Deencapsulation.invoke(daemon, "tryFinishTxnSync", state, manager);
    }
}
