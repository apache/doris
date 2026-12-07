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

package org.apache.doris.insertoverwrite;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.FeConstants;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TCreatePartitionRequest;
import org.apache.doris.thrift.TCreatePartitionResult;
import org.apache.doris.thrift.TNullableStringLiteral;
import org.apache.doris.thrift.TReplacePartitionRequest;
import org.apache.doris.thrift.TReplacePartitionResult;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class AutomaticOverwritePartitionTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase("overwrite_auto");
    }

    private OlapTable create(String name) throws Exception {
        createTable("CREATE TABLE overwrite_auto." + name + " (id INT, dt DATE NOT NULL) "
                + "DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(dt, 'day')) "
                + "(PARTITION p20240101000000 VALUES [('2024-01-01'), ('2024-01-02'))) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        return (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("overwrite_auto")
                .getTableOrAnalysisException(name);
    }

    private TCreatePartitionRequest request(OlapTable table, long group, String... days) {
        TCreatePartitionRequest request = new TCreatePartitionRequest().setDbId(table.getDatabase().getId())
                .setTableId(table.getId()).setOverwriteGroupId(group);
        for (String day : days) {
            request.addToPartitionValues(List.of(new TNullableStringLiteral().setValue(day)));
        }
        return request;
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void groupOwnedFormalPartitionSurvivesSuccessFailureAndTakeover(int outcome) throws Exception {
        OlapTable table = create("lifecycle_" + outcome);
        InsertOverwriteManager manager = Env.getCurrentEnv().getInsertOverwriteManager();
        FrontendServiceImpl service = new FrontendServiceImpl(ExecuteEnv.getInstance());
        long group = manager.registerTaskGroup(table.getId());
        long existing = table.getPartition("p20240101000000").getId();
        TCreatePartitionRequest request = request(table, group, "2024-01-01", "2024-01-02");
        TCreatePartitionResult first = service.createPartition(request);
        Assertions.assertEquals(TStatusCode.OK, first.getStatus().getStatusCode(), first.toString());
        Assertions.assertEquals(List.of(existing), first.getPartitionIdsToReplace());
        long created = first.getPartitions().stream().filter(p -> p.getId() != existing).findFirst().get().getId();
        // The second writer learns the same decision, even though the formal partition now exists.
        Assertions.assertEquals(List.of(existing), service.createPartition(request).getPartitionIdsToReplace());
        long otherGroup = manager.registerTaskGroup(table.getId());
        Assertions.assertEquals(2, service.createPartition(request(table, otherGroup,
                "2024-01-01", "2024-01-02")).getPartitionIdsToReplaceSize());
        manager.taskGroupFail(otherGroup);

        TReplacePartitionRequest replace = new TReplacePartitionRequest().setDbId(request.getDbId())
                .setTableId(table.getId()).setOverwriteGroupId(group).setPartitionIds(List.of(created, existing));
        TReplacePartitionResult replaced = service.replacePartition(replace);
        Assertions.assertEquals(TStatusCode.OK, replaced.getStatus().getStatusCode(), replaced.toString());
        Assertions.assertEquals(created, replaced.getPartitions().get(0).getId());
        long temporary = replaced.getPartitions().get(1).getId();
        Assertions.assertNotEquals(existing, temporary);
        Assertions.assertEquals(replaced.getPartitions(), service.replacePartition(replace).getPartitions());
        Assertions.assertEquals(1, table.getTempPartitions().getAllPartitions().size());
        if (outcome == 0) {
            manager.taskGroupSuccess(group, table, false);
            Assertions.assertEquals(temporary, table.getPartition("p20240101000000").getId());
        } else if (outcome == 1) {
            manager.taskGroupFail(group);
            Assertions.assertEquals(existing, table.getPartition("p20240101000000").getId());
        } else {
            manager.allTaskFail();
            Assertions.assertEquals(existing, table.getPartition("p20240101000000").getId());
        }
        Assertions.assertNotNull(table.getPartition(created));
        Assertions.assertEquals(2, table.getPartitionNum());
        Assertions.assertTrue(table.getTempPartitions().isEmpty());
        Assertions.assertNull(manager.getLock(group));
        TCreatePartitionResult expired = service.createPartition(request(table, group, "2024-01-03"));
        Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, expired.getStatus().getStatusCode());
        Assertions.assertEquals(2, table.getPartitionNum());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void concurrentCreatorsShareOwnershipOnlyWithinTheirGroup(boolean sameGroup) throws Exception {
        OlapTable table = create("concurrent_" + sameGroup);
        InsertOverwriteManager manager = Env.getCurrentEnv().getInsertOverwriteManager();
        long first = manager.registerTaskGroup(table.getId());
        long second = sameGroup ? first : manager.registerTaskGroup(table.getId());
        CyclicBarrier beforePublication = new CyclicBarrier(2);
        Env env = Mockito.spy(Env.getCurrentEnv());
        if (!sameGroup) {
            // Both groups plan the missing name before either publishes it. Only the
            // Catalog call that actually publishes it can claim ownership.
            Mockito.doAnswer(invocation -> {
                beforePublication.await(30, TimeUnit.SECONDS);
                return invocation.callRealMethod();
            }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                    Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        }
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            List<Future<TCreatePartitionResult>> pending = new ArrayList<>();
            for (long group : List.of(first, second)) {
                pending.add(workers.submit(() -> {
                    try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                        mocked.when(Env::getCurrentEnv).thenReturn(env);
                        if (sameGroup) {
                            beforePublication.await(30, TimeUnit.SECONDS);
                        }
                        return new FrontendServiceImpl(ExecuteEnv.getInstance())
                                .createPartition(request(table, group, "2024-01-02"));
                    }
                }));
            }
            List<TCreatePartitionResult> results = new ArrayList<>();
            for (Future<TCreatePartitionResult> future : pending) {
                TCreatePartitionResult result = future.get(60, TimeUnit.SECONDS);
                Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
                results.add(result);
            }
            Assertions.assertEquals(results.get(0).getPartitions().get(0).getId(),
                    results.get(1).getPartitions().get(0).getId());
            Assertions.assertEquals(sameGroup ? 0 : 1,
                    results.stream().mapToInt(TCreatePartitionResult::getPartitionIdsToReplaceSize).sum());
            Assertions.assertEquals(2, table.getPartitionNum());
        } finally {
            workers.shutdownNow();
            manager.taskGroupFail(first);
            if (!sameGroup) {
                manager.taskGroupFail(second);
            }
        }
    }

    @Test
    void failureRetiresGroupWhilePartitionCreationIsBlocked() throws Exception {
        OlapTable table = create("cancel_during_creation");
        InsertOverwriteManager manager = Env.getCurrentEnv().getInsertOverwriteManager();
        long group = manager.registerTaskGroup(table.getId());
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch finishCreation = new CountDownLatch(1);
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            creating.countDown();
            Assertions.assertTrue(finishCreation.await(30, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            Future<TCreatePartitionResult> creation = workers.submit(() -> {
                try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                    mocked.when(Env::getCurrentEnv).thenReturn(env);
                    return new FrontendServiceImpl(ExecuteEnv.getInstance())
                            .createPartition(request(table, group, "2024-01-02"));
                }
            });
            Assertions.assertTrue(creating.await(30, TimeUnit.SECONDS));
            Future<?> failure = workers.submit(() -> manager.taskGroupFail(group));
            // Cleanup must complete while the Catalog's independent tablet wait remains blocked.
            Assertions.assertDoesNotThrow(() -> failure.get(5, TimeUnit.SECONDS));
            Assertions.assertNull(manager.getLock(group));
            Assertions.assertFalse(creation.isDone());
            finishCreation.countDown();
            TCreatePartitionResult result = creation.get(30, TimeUnit.SECONDS);
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode(), result.toString());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).contains("cannot find task group"));
            // A late formal ADD can finish, but it must not resurrect the failed group's ownership.
            Assertions.assertNotNull(table.getPartition("p20240102000000"));
            Assertions.assertNull(manager.getLock(group));
        } finally {
            finishCreation.countDown();
            workers.shutdown();
            Assertions.assertTrue(workers.awaitTermination(30, TimeUnit.SECONDS));
            if (manager.getLock(group) != null) {
                manager.taskGroupFail(group);
            }
        }
    }

    @Test
    void failureRetiresGroupWhileReplacementCreationIsBlocked() throws Exception {
        OlapTable table = create("cancel_during_replacement");
        InsertOverwriteManager manager = Env.getCurrentEnv().getInsertOverwriteManager();
        long group = manager.registerTaskGroup(table.getId());
        long existing = table.getPartition("p20240101000000").getId();
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch finishCreation = new CountDownLatch(1);
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            creating.countDown();
            Assertions.assertTrue(finishCreation.await(30, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(env).addPartitionLike(Mockito.any(), Mockito.eq(table.getName()), Mockito.any());
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            Future<TReplacePartitionResult> creation = workers.submit(() -> {
                try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                    mocked.when(Env::getCurrentEnv).thenReturn(env);
                    return new FrontendServiceImpl(ExecuteEnv.getInstance()).replacePartition(
                            new TReplacePartitionRequest().setDbId(table.getDatabase().getId())
                                    .setTableId(table.getId()).setOverwriteGroupId(group)
                                    .setPartitionIds(List.of(existing)));
                }
            });
            Assertions.assertTrue(creating.await(30, TimeUnit.SECONDS));
            Future<?> failure = workers.submit(() -> manager.taskGroupFail(group));
            Assertions.assertDoesNotThrow(() -> failure.get(5, TimeUnit.SECONDS));
            Assertions.assertNull(manager.getLock(group));
            Assertions.assertFalse(creation.isDone());
            finishCreation.countDown();
            TReplacePartitionResult result = creation.get(30, TimeUnit.SECONDS);
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode(), result.toString());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).contains("cannot find task group"));
            Assertions.assertTrue(table.getTempPartitions().isEmpty());
            Assertions.assertEquals(existing, table.getPartition("p20240101000000").getId());
        } finally {
            finishCreation.countDown();
            workers.shutdown();
            Assertions.assertTrue(workers.awaitTermination(30, TimeUnit.SECONDS));
            if (manager.getLock(group) != null) {
                manager.taskGroupFail(group);
            }
        }
    }

    @Test
    void takeoverDiscardsCheckpointedGroupsWithoutRuntimeOwnership() {
        InsertOverwriteManager manager = new InsertOverwriteManager();
        long group = manager.registerTaskGroup(1);
        manager.recordCreatedPartition(group, 2);
        InsertOverwriteManager restored = GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(manager), InsertOverwriteManager.class);
        Assertions.assertNotNull(restored.getLock(group));
        restored.allTaskFail();
        Assertions.assertNull(restored.getLock(group));
    }
}
