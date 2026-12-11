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

package org.apache.doris.qe.runtime;

import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.proto.InternalService.PExecPlanFragmentResult;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.qe.CoordinatorContext;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

class PipelineExecutionTaskTest {
    @Test
    void timeoutStatusPreventsFragmentDispatch() throws Exception {
        CoordinatorContext coordinatorContext = Mockito.mock(CoordinatorContext.class);
        Deencapsulation.setField(coordinatorContext, "timeoutDeadline", (Supplier<Long>) () -> Long.MAX_VALUE);
        Mockito.when(coordinatorContext.withLock(ArgumentMatchers.<Callable<Object>>any()))
                .thenAnswer(invocation -> invocation.<Callable<Object>>getArgument(0).call());
        Mockito.when(coordinatorContext.readCloneStatus())
                .thenReturn(new Status(TStatusCode.TIMEOUT, "timeout before fragment dispatch"));

        MultiFragmentsPipelineTask fragmentsTask = mockFragmentTask(10001L);
        PipelineExecutionTask executionTask = new PipelineExecutionTask(
                coordinatorContext,
                Mockito.mock(BackendServiceProxy.class),
                Collections.singletonMap(Mockito.mock(BackendWorker.class), fragmentsTask));

        UserException exception = Assertions.assertThrows(UserException.class, executionTask::execute);

        Assertions.assertTrue(exception.getMessage().contains("timeout before fragment dispatch"));
        Mockito.verify(fragmentsTask, Mockito.never()).sendPhaseOneRpc(ArgumentMatchers.anyBoolean());
        Assertions.assertTrue(executionTask.getDispatchedBackendIdsForAudit().isEmpty());
    }

    @Test
    void loadProcessorCancelToleratesTaskPublishedBeforeLatch() {
        LoadProcessor processor = Mockito.mock(LoadProcessor.class, Mockito.CALLS_REAL_METHODS);
        PipelineExecutionTask task = Mockito.mock(PipelineExecutionTask.class);
        Mockito.when(task.getChildrenTasks()).thenReturn(Collections.emptyMap());
        Deencapsulation.setField(processor, "executionTask", java.util.Optional.of(task));
        // AfterSetPipelineExecutionTask has not created the latch yet (Objenesis skipped the constructor).
        Deencapsulation.setField(processor, "latch", java.util.Optional.empty());
        // latch deliberately stays Optional.empty(): the window between executionTask publication and
        // afterSetPipelineExecutionTask creating the latch must not throw out of the coordinator cleanup.
        Assertions.assertDoesNotThrow(() ->
                processor.cancel(new Status(TStatusCode.TIMEOUT, "cancel during publication")));
    }

    @Test
    void auditBackendsTrackActualDispatchAndSurvivePhaseTwo() throws Exception {
        CoordinatorContext context = mockDispatchContext();
        Mockito.when(context.twoPhaseExecution()).thenReturn(true);
        MultiFragmentsPipelineTask first = mockFragmentTask(101L);
        MultiFragmentsPipelineTask second = mockFragmentTask(102L);
        PipelineExecutionTask task = executionTask(context, first, second);
        task.execute();
        Set<Long> snapshot = task.getDispatchedBackendIdsForAudit();
        Assertions.assertEquals(ImmutableSet.of(101L, 102L), snapshot);
        Assertions.assertThrows(UnsupportedOperationException.class, () -> snapshot.add(103L));
        Mockito.verify(first).sendPhaseOneRpc(true);
        Mockito.verify(second).sendPhaseTwoRpc();

        Mockito.when(context.readCloneStatus()).thenReturn(new Status(TStatusCode.TIMEOUT, "new execution"));
        Assertions.assertThrows(UserException.class, task::execute);
        Assertions.assertTrue(task.getDispatchedBackendIdsForAudit().isEmpty());
        Assertions.assertEquals(ImmutableSet.of(101L, 102L), snapshot);
    }

    @Test
    void auditBackendsIncludeThrowingDispatchButNotUnattemptedBackends() throws Exception {
        CoordinatorContext context = mockDispatchContext();
        MultiFragmentsPipelineTask first = mockFragmentTask(101L);
        MultiFragmentsPipelineTask second = mockFragmentTask(102L);
        MultiFragmentsPipelineTask third = mockFragmentTask(103L);
        Mockito.when(second.sendPhaseOneRpc(false)).thenThrow(new IllegalStateException("send failure"));
        PipelineExecutionTask task = executionTask(context, first, second, third);
        Assertions.assertThrows(IllegalStateException.class, task::execute);
        Assertions.assertEquals(ImmutableSet.of(101L, 102L), task.getDispatchedBackendIdsForAudit());
        Mockito.verify(third, Mockito.never()).sendPhaseOneRpc(ArgumentMatchers.anyBoolean());
    }

    private static CoordinatorContext mockDispatchContext() throws Exception {
        CoordinatorContext context = Mockito.mock(CoordinatorContext.class);
        Deencapsulation.setField(context, "timeoutDeadline", (Supplier<Long>) () -> Long.MAX_VALUE);
        Deencapsulation.setField(context, "queryOptions", new TQueryOptions());
        Deencapsulation.setField(context, "queryId", new TUniqueId(1L, 2L));
        Mockito.when(context.withLock(ArgumentMatchers.<Callable<Object>>any()))
                .thenAnswer(invocation -> invocation.<Callable<Object>>getArgument(0).call());
        Mockito.when(context.readCloneStatus()).thenReturn(Status.OK);
        return context;
    }

    private static PipelineExecutionTask executionTask(CoordinatorContext context,
            MultiFragmentsPipelineTask... fragments) {
        Map<BackendWorker, MultiFragmentsPipelineTask> tasks = new LinkedHashMap<>();
        for (MultiFragmentsPipelineTask fragment : fragments) {
            tasks.put(Mockito.mock(BackendWorker.class), fragment);
        }
        return new PipelineExecutionTask(context, Mockito.mock(BackendServiceProxy.class), tasks);
    }

    private static MultiFragmentsPipelineTask mockFragmentTask(long backendId) {
        MultiFragmentsPipelineTask task = Mockito.mock(MultiFragmentsPipelineTask.class);
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getId()).thenReturn(backendId);
        Mockito.when(task.getBackend()).thenReturn(backend);
        Mockito.when(task.getChildrenTasks()).thenReturn(Collections.emptyMap());
        Mockito.when(backend.getBrpcAddress()).thenReturn(new TNetworkAddress("127.0.0.1", (int) backendId));
        PExecPlanFragmentResult result = PExecPlanFragmentResult.newBuilder()
                .setStatus(PStatus.newBuilder().setStatusCode(TStatusCode.OK.getValue())).build();
        Mockito.when(task.sendPhaseOneRpc(ArgumentMatchers.anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(result));
        Mockito.when(task.sendPhaseTwoRpc()).thenReturn(CompletableFuture.completedFuture(result));
        return task;
    }
}
