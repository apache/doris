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

import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter;
import org.apache.doris.nereids.trees.plans.distribute.PipelineDistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.AssignedJob;
import org.apache.doris.planner.ResultSink;
import org.apache.doris.qe.protocol.BackendResult;
import org.apache.doris.qe.protocol.ResultDelivery;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;

public class CoordinatorFlightEndpointsTest {
    private static final TUniqueId QUERY_ID = new TUniqueId(1, 2);

    @Test
    public void parallelInstancesShareOneEndpointPerBackend() throws Exception {
        List<BackendResult.Part> parts = resultParts(true, ResultDelivery.PULLED, 1, 8);
        Assertions.assertEquals(1, parts.size());
        Assertions.assertEquals(QUERY_ID, parts.get(0).resultId());
    }

    @Test
    public void parallelEndpointsRetainAllResultBackendsInOrder() throws Exception {
        List<BackendResult.Part> parts = resultParts(true, ResultDelivery.PULLED, 6, 8);
        Assertions.assertEquals(6, parts.size());
        for (int i = 0; i < parts.size(); i++) {
            Assertions.assertEquals(QUERY_ID, parts.get(i).resultId());
            Assertions.assertEquals(new TNetworkAddress("127.0.0.1", 8100 + i),
                    parts.get(i).backend().getBrpcAddress());
        }
    }

    @Test
    public void sharedFlightAddressDoesNotMergeDifferentBackends() throws Exception {
        List<BackendResult.Part> parts = resultParts(true, ResultDelivery.PULLED, 2, 2);
        Assertions.assertEquals(2, parts.size());
        Assertions.assertEquals(parts.get(0).backend().getArrowFlightAddress(),
                parts.get(1).backend().getArrowFlightAddress());
        Assertions.assertNotEquals(parts.get(0).backend().getBrpcAddress(),
                parts.get(1).backend().getBrpcAddress());
    }

    @Test
    public void nonParallelEndpointsKeepDistinctInstanceIds() throws Exception {
        List<BackendResult.Part> parts = resultParts(false, ResultDelivery.PULLED, 1, 2);
        Assertions.assertEquals(2, parts.size());
        Assertions.assertEquals(new TUniqueId(2, 0), parts.get(0).resultId());
        Assertions.assertEquals(new TUniqueId(2, 1), parts.get(1).resultId());
    }

    // This frontend fetches the rows itself, as it does for a query of its own.
    @Test
    public void relayedResultHasNoPartsToPull() throws Exception {
        Assertions.assertTrue(resultParts(true, ResultDelivery.RELAYED, 2, 8).isEmpty());
    }

    private List<BackendResult.Part> resultParts(boolean parallel, ResultDelivery resultDelivery,
            int backendCount, int instancesPerBackend) throws Exception {
        ConnectContext context = new ConnectContext(new FlightProtocolAdapter("test-peer-identity"));
        context.getSessionVariable().setEnableParallelResultSink(parallel);
        CoordinatorContext coordinatorContext = Mockito.mock(CoordinatorContext.class);
        setContextField(coordinatorContext, "connectContext", context);
        setContextField(coordinatorContext, "dataSink", Mockito.mock(ResultSink.class));
        setContextField(coordinatorContext, "resultDelivery", resultDelivery);
        PipelineDistributedPlan plan = Mockito.mock(PipelineDistributedPlan.class, Mockito.RETURNS_DEEP_STUBS);
        List<AssignedJob> jobs = new ArrayList<>();
        for (int i = 0; i < backendCount; i++) {
            Backend backend = new Backend(i + 1, "127.0.0.1", 9000 + i);
            backend.setBrpcPort(8100 + i);
            // Backend identity must remain distinct even when Flight locations are shared.
            backend.setArrowFlightSqlPort(8050);
            for (int j = 0; j < instancesPerBackend; j++) {
                AssignedJob job = Mockito.mock(AssignedJob.class);
                Mockito.when(job.getAssignedWorker()).thenReturn(new BackendWorker(0, backend));
                Mockito.when(job.instanceId()).thenReturn(new TUniqueId(2, i * instancesPerBackend + j));
                jobs.add(job);
            }
        }
        Mockito.when(plan.getInstanceJobs()).thenReturn(ImmutableList.copyOf(jobs));
        Mockito.when(plan.getFragmentJob().getFragment().getOutputExprs()).thenReturn(new ArrayList<>());
        Coordinator coordinator = Mockito.mock(Coordinator.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(QUERY_ID).when(coordinator).getQueryId();
        coordinator.processTopSink(coordinatorContext, plan);
        return coordinator.getResultParts();
    }

    private void setContextField(CoordinatorContext context, String name, Object value) throws Exception {
        Field field = CoordinatorContext.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(context, value);
    }
}
