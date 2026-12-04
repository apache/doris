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

package org.apache.doris.qe;

import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.planner.AggregationNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.proto.InternalService.PExecPlanFragmentResult;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.qe.runtime.MultiFragmentsPipelineTask;
import org.apache.doris.qe.runtime.PipelineExecutionTask;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

class AdaptiveDecimalAdmissionTest {
    @Test
    void queuedPlanChecksItsAssignedProcessAndCapabilityAtDispatch() throws Exception {
        PlanFragment fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(fragment.getAdaptiveDecimalBackend()).thenReturn(new PlanFragment.AdaptiveDecimalBackend(7, 100));
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getProcessEpoch()).thenReturn(100L);
        Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(true);

        Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> id == 7 ? backend : null);
        Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(false);
        Assertions.assertThrows(Coordinator.AdaptiveDecimalReplanException.class,
                () -> Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> backend));

        Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(true);
        Mockito.when(backend.getProcessEpoch()).thenReturn(101L);
        Assertions.assertThrows(Coordinator.AdaptiveDecimalReplanException.class,
                () -> Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> backend));
        Assertions.assertThrows(Coordinator.AdaptiveDecimalReplanException.class,
                () -> Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"before-send", "during-prepare", "stale-heartbeat", "unchanged", "wrong-function",
            "extra-text", "extra-message", "wrong-worker", "ordinary-signature"})
    void prepareFailureRequiresEvidenceForThisBackendAndPlan(String change) throws Exception {
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getId()).thenReturn(7L);
        Mockito.when(backend.getBrpcAddress()).thenReturn(new TNetworkAddress("127.0.0.1", 8060));
        Mockito.when(backend.getProcessEpoch()).thenReturn(100L);
        Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(true);
        PlanFragment fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(fragment.getAdaptiveDecimalBackend()).thenReturn(new PlanFragment.AdaptiveDecimalBackend(7, 100));
        AggregationNode producer = Mockito.mock(AggregationNode.class);
        Mockito.when(fragment.getPlanRoot()).thenReturn(producer);
        Mockito.when(producer.sendsAdaptiveDecimalFunction("__doris_adaptive_decimal_sum")).thenReturn(true);
        CoordinatorContext context = Mockito.mock(CoordinatorContext.class);
        Deencapsulation.setField(context, "fragments", List.of(fragment));
        Mockito.doCallRealMethod().when(context).checkAdaptiveDecimalPrepareFailure(
                Mockito.anyLong(), Mockito.any(PStatus.class));
        Deencapsulation.setField(context, "timeoutDeadline", (Supplier<Long>) () -> Long.MAX_VALUE);
        Deencapsulation.setField(context, "queryOptions", new TQueryOptions());
        Deencapsulation.setField(context, "queryId", new TUniqueId(1, 2));
        Mockito.when(context.withLock(ArgumentMatchers.<Callable<Object>>any()))
                .thenAnswer(invocation -> invocation.<Callable<Object>>getArgument(0).call());
        Mockito.when(context.readCloneStatus()).thenReturn(Status.OK);
        Mockito.when(context.twoPhaseExecution()).thenReturn(true);
        Mockito.doAnswer(invocation -> {
            Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> backend);
            return null;
        }).when(context).validateAdaptiveDecimalBackend();

        context.validateAdaptiveDecimalBackend(); // Admission succeeded.
        MultiFragmentsPipelineTask worker = Mockito.mock(MultiFragmentsPipelineTask.class);
        Mockito.when(worker.getChildrenTasks()).thenReturn(Map.of());
        Mockito.when(worker.getBackend()).thenReturn(backend);
        Mockito.when(worker.sendPhaseOneRpc(true)).thenAnswer(invocation -> {
            if (change.equals("during-prepare")) {
                Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(false);
            }
            String function = switch (change) {
                case "ordinary-signature" -> "sum(decimalv3(15,2))";
                case "wrong-function" -> "__doris_adaptive_decimal_avg";
                default -> "__doris_adaptive_decimal_sum";
            };
            String missing = "(172.17.0.10)[INTERNAL_ERROR]Agg Function " + function + " is not implemented";
            PStatus.Builder status = PStatus.newBuilder().setStatusCode(TStatusCode.INTERNAL_ERROR.getValue());
            switch (change) {
                case "unchanged", "during-prepare" -> status.addErrorMsgs("prepare rejected");
                case "extra-text" -> status.addErrorMsgs(missing + " (another error)");
                case "extra-message" -> status.addErrorMsgs(missing).addErrorMsgs("another error");
                default -> status.addErrorMsgs(missing);
            }
            return CompletableFuture.completedFuture(PExecPlanFragmentResult.newBuilder().setStatus(status).build());
        });
        if (change.equals("wrong-worker")) {
            Mockito.when(backend.getId()).thenReturn(8L);
        }
        if (change.equals("before-send")) {
            Mockito.when(backend.getProcessEpoch()).thenReturn(101L);
        }
        PipelineExecutionTask task = new PipelineExecutionTask(context,
                Map.of(Mockito.mock(BackendWorker.class), worker));
        UserException error = Assertions.assertThrows(UserException.class, task::execute);
        Assertions.assertEquals(List.of("before-send", "during-prepare", "stale-heartbeat").contains(change),
                error instanceof Coordinator.AdaptiveDecimalReplanException);
        if (change.equals("unchanged")) {
            Assertions.assertTrue(error.getMessage().contains("prepare rejected"));
        }
        Mockito.verify(worker, Mockito.times(change.equals("before-send") ? 0 : 1)).sendPhaseOneRpc(true);
        Mockito.verify(worker, Mockito.never()).sendPhaseTwoRpc();
    }

    @Test
    void ordinaryPlanNeedsNoBackendCheck() throws Exception {
        PlanFragment ordinary = Mockito.mock(PlanFragment.class);
        Coordinator.validateAdaptiveDecimalBackend(List.of(ordinary), id -> {
            throw new AssertionError("ordinary aggregate must not require a private state capability");
        });
    }
}
