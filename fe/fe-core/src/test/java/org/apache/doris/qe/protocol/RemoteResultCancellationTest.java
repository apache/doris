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

package org.apache.doris.qe.protocol;

import org.apache.doris.common.Status;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.protocol.BackendResultTestSupport.Query;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class RemoteResultCancellationTest {
    private static final TUniqueId QUERY = new TUniqueId(10L, 20L);
    private static final TUniqueId FIRST = new TUniqueId(10L, 21L);
    private static final TUniqueId SECOND = new TUniqueId(10L, 22L);
    private static final TNetworkAddress FINISHED_BE = new TNetworkAddress("127.0.0.1", 8001);
    private static final TNetworkAddress ACTIVE_BE = new TNetworkAddress("127.0.0.1", 8002);

    // The result of a query, in one part, that this frontend has nothing left to release for.
    private static BackendResult result(TUniqueId queryId, TUniqueId resultId) {
        return BackendResultTestSupport.resultOf(Mockito.mock(Query.class), queryId, resultId, false);
    }

    @Test
    public void cancelReachesAllBackendsWithoutLiveCoordinatorOrResultFragment() throws Exception {
        RemoteResultCancellation routes =
                new RemoteResultCancellation(() -> 0L, RemoteResultCancellation.MAX_ROUTED_RESULTS,
                        RemoteResultCancellation.MAX_ROUTED_BACKENDS);
        // The selected endpoint and its coordinator have finished; only routing metadata survives.
        routes.register(QUERY, ImmutableList.of(FIRST, SECOND), ImmutableList.of(FINISHED_BE, ACTIVE_BE), 120);
        BackendServiceProxy proxy = BackendResultTestSupport.cancellingProxy(QUERY);
        try (MockedStatic<BackendServiceProxy> mocked = Mockito.mockStatic(BackendServiceProxy.class)) {
            mocked.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertEquals(TStatusCode.OK, routes.cancel(FIRST).getStatusCode());
            Mockito.verify(proxy).cancelPipelineXPlanFragmentAsync(Mockito.eq(FINISHED_BE),
                    Mockito.eq(QUERY), Mockito.any());
            Mockito.verify(proxy).cancelPipelineXPlanFragmentAsync(Mockito.eq(ACTIVE_BE),
                    Mockito.eq(QUERY), Mockito.any());
        }
        Assertions.assertEquals(TStatusCode.NOT_FOUND, routes.cancel(SECOND).getStatusCode());
        Assertions.assertEquals(0, routes.routedResults());
    }

    @Test
    public void applicationErrorKeepsRouteForRetry() throws Exception {
        RemoteResultCancellation routes =
                new RemoteResultCancellation(() -> 0L, RemoteResultCancellation.MAX_ROUTED_RESULTS,
                        RemoteResultCancellation.MAX_ROUTED_BACKENDS);
        routes.register(QUERY, ImmutableList.of(FIRST), ImmutableList.of(ACTIVE_BE), 120);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.eq(QUERY), Mockito.any()))
                .thenReturn(Futures.immediateFuture(BackendResultTestSupport.answer(TStatusCode.CANCELLED)),
                        Futures.immediateFuture(BackendResultTestSupport.answer(TStatusCode.OK)));
        try (MockedStatic<BackendServiceProxy> mocked = Mockito.mockStatic(BackendServiceProxy.class)) {
            mocked.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertEquals(TStatusCode.CANCELLED, routes.cancel(FIRST).getStatusCode());
            Assertions.assertEquals(TStatusCode.OK, routes.cancel(FIRST).getStatusCode());
        }
    }

    @Test
    public void routesExpireAfterExecutionTimeout() {
        AtomicLong clock = new AtomicLong();
        RemoteResultCancellation routes =
                new RemoteResultCancellation(clock::get, RemoteResultCancellation.MAX_ROUTED_RESULTS,
                        RemoteResultCancellation.MAX_ROUTED_BACKENDS);
        routes.register(QUERY, ImmutableList.of(FIRST, SECOND), ImmutableList.of(ACTIVE_BE), 120);
        clock.set(TimeUnit.SECONDS.toNanos(126));
        Assertions.assertEquals(TStatusCode.NOT_FOUND, routes.cancel(FIRST).getStatusCode());
        Assertions.assertEquals(TStatusCode.NOT_FOUND, routes.cancel(SECOND).getStatusCode());
        // An expired route that no stream reported leaves at the next registration.
        routes.register(QUERY, ImmutableList.of(FIRST, SECOND), ImmutableList.of(ACTIVE_BE), 120);
        clock.set(TimeUnit.SECONDS.toNanos(252));
        routes.register(new TUniqueId(11L, 20L), ImmutableList.of(new TUniqueId(11L, 21L)),
                ImmutableList.of(ACTIVE_BE), 120);
        Assertions.assertEquals(1, routes.routedResults());
    }

    // The client reads a query's results from the BEs, so it can still hold a stream of the query open, and
    // close it early, after this frontend has released the query.
    @Test
    public void routeOutlivesTheResult() throws Exception {
        TUniqueId query = new TUniqueId(30L, 40L);
        TUniqueId resultId = new TUniqueId(30L, 41L);
        Coordinator coord = Mockito.mock(Coordinator.class);
        Mockito.when(coord.getBackendBrpcAddresses()).thenReturn(ImmutableList.of(ACTIVE_BE));
        Mockito.when(coord.getQueryOptions()).thenReturn(new TQueryOptions().setExecutionTimeout(120));
        BackendResult result = result(query, resultId);
        BackendServiceProxy proxy = BackendResultTestSupport.cancellingProxy(query);
        try (MockedStatic<BackendServiceProxy> mocked = Mockito.mockStatic(BackendServiceProxy.class)) {
            mocked.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            RemoteResultCancellation.INSTANCE.register(result, coord);
            result.close();
            Assertions.assertEquals(TStatusCode.OK,
                    RemoteResultCancellation.INSTANCE.cancel(resultId).getStatusCode());
            Mockito.verify(proxy).cancelPipelineXPlanFragmentAsync(Mockito.eq(ACTIVE_BE), Mockito.eq(query),
                    Mockito.any());
        }
    }

    // With routes outliving their sessions, the bound is what keeps the registry from growing with the query
    // rate. The oldest routes, the likeliest to belong to streams that ended, give way first, and as a whole.
    @Test
    public void boundDropsWholeRoutesOldestFirst() throws Exception {
        RemoteResultCancellation routes =
                new RemoteResultCancellation(() -> 0L, 3, RemoteResultCancellation.MAX_ROUTED_BACKENDS);
        TUniqueId oldQuery = new TUniqueId(50L, 1L);
        TUniqueId newQuery = new TUniqueId(51L, 1L);
        TUniqueId oldSecond = new TUniqueId(50L, 3L);
        TUniqueId newFirst = new TUniqueId(51L, 2L);
        routes.register(oldQuery, ImmutableList.of(new TUniqueId(50L, 2L), oldSecond),
                ImmutableList.of(ACTIVE_BE), 120);
        routes.register(newQuery, ImmutableList.of(newFirst, new TUniqueId(51L, 3L)),
                ImmutableList.of(ACTIVE_BE), 120);
        Assertions.assertEquals(2, routes.routedResults());
        Assertions.assertEquals(TStatusCode.NOT_FOUND, routes.cancel(oldSecond).getStatusCode());
        BackendServiceProxy proxy = BackendResultTestSupport.cancellingProxy(newQuery);
        try (MockedStatic<BackendServiceProxy> mocked = Mockito.mockStatic(BackendServiceProxy.class)) {
            mocked.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertEquals(TStatusCode.OK, routes.cancel(newFirst).getStatusCode());
        }
    }

    // A route keeps the addresses of all BEs of its query, so the registry bounds those as well, whatever the
    // size of the cluster: a registration that takes them past the bound pushes out the oldest routes as a whole.
    @Test
    public void boundCountsRetainedBackends() throws Exception {
        RemoteResultCancellation routes = new RemoteResultCancellation(() -> 0L, 100, 4);
        TUniqueId oldQuery = new TUniqueId(60L, 1L);
        TUniqueId newQuery = new TUniqueId(61L, 1L);
        TUniqueId oldFirst = new TUniqueId(60L, 2L);
        TUniqueId oldSecond = new TUniqueId(60L, 3L);
        TUniqueId newFirst = new TUniqueId(61L, 2L);
        routes.register(oldQuery, ImmutableList.of(oldFirst, oldSecond),
                ImmutableList.of(FINISHED_BE, ACTIVE_BE, new TNetworkAddress("127.0.0.1", 8003)), 120);
        Assertions.assertEquals(3, routes.routedBackends());
        routes.register(newQuery, ImmutableList.of(newFirst), ImmutableList.of(FINISHED_BE, ACTIVE_BE), 120);
        Assertions.assertEquals(1, routes.routedResults());
        Assertions.assertEquals(2, routes.routedBackends());
        Assertions.assertEquals(TStatusCode.NOT_FOUND, routes.cancel(oldFirst).getStatusCode());
        Assertions.assertEquals(TStatusCode.NOT_FOUND, routes.cancel(oldSecond).getStatusCode());
        BackendServiceProxy proxy = BackendResultTestSupport.cancellingProxy(newQuery);
        try (MockedStatic<BackendServiceProxy> mocked = Mockito.mockStatic(BackendServiceProxy.class)) {
            mocked.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertEquals(TStatusCode.OK, routes.cancel(newFirst).getStatusCode());
        }
        Assertions.assertEquals(0, routes.routedBackends());
    }

    // A result that no client can pull gives up its route as a whole: the route goes with any of its result ids,
    // and its addresses go with it.
    @Test
    public void unregisterDropsWholeRoutes() {
        RemoteResultCancellation routes =
                new RemoteResultCancellation(() -> 0L, RemoteResultCancellation.MAX_ROUTED_RESULTS,
                        RemoteResultCancellation.MAX_ROUTED_BACKENDS);
        routes.register(QUERY, ImmutableList.of(FIRST, SECOND), ImmutableList.of(FINISHED_BE, ACTIVE_BE), 120);
        BackendResult result = result(QUERY, FIRST);
        routes.unregister(result);
        Assertions.assertEquals(0, routes.routedResults());
        Assertions.assertEquals(0, routes.routedBackends());
        Assertions.assertEquals(TStatusCode.NOT_FOUND, routes.cancel(SECOND).getStatusCode());
        // Nothing is left to drop the second time.
        routes.unregister(result);
        Assertions.assertEquals(0, routes.routedResults());
        Assertions.assertEquals(0, routes.routedBackends());
    }

    // Cancelling a result along its route tells all BEs of its query, drops the route without waiting for the BEs,
    // and leaves the routes of other queries alone.
    @Test
    public void cancellingAResultDoesNotWaitAndDropsItsRoute() throws Exception {
        RemoteResultCancellation routes =
                new RemoteResultCancellation(() -> 0L, RemoteResultCancellation.MAX_ROUTED_RESULTS,
                        RemoteResultCancellation.MAX_ROUTED_BACKENDS);
        TUniqueId otherQuery = new TUniqueId(12L, 20L);
        TUniqueId otherResult = new TUniqueId(12L, 21L);
        routes.register(QUERY, ImmutableList.of(FIRST), ImmutableList.of(FINISHED_BE, ACTIVE_BE), 120);
        routes.register(otherQuery, ImmutableList.of(otherResult), ImmutableList.of(ACTIVE_BE), 120);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        // The BEs never answer.
        Mockito.when(proxy.cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(SettableFuture.create());
        try (MockedStatic<BackendServiceProxy> mocked = Mockito.mockStatic(BackendServiceProxy.class)) {
            mocked.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            long start = System.nanoTime();
            routes.cancel(result(QUERY, FIRST), new Status(TStatusCode.CANCELLED, "get flight info failed"));
            Assertions.assertTrue(System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(500));
            Mockito.verify(proxy).cancelPipelineXPlanFragmentAsync(Mockito.eq(FINISHED_BE),
                    Mockito.eq(QUERY), Mockito.any());
            Mockito.verify(proxy).cancelPipelineXPlanFragmentAsync(Mockito.eq(ACTIVE_BE),
                    Mockito.eq(QUERY), Mockito.any());
            Mockito.verify(proxy, Mockito.never()).cancelPipelineXPlanFragmentAsync(Mockito.any(),
                    Mockito.eq(otherQuery), Mockito.any());
        }
        Assertions.assertEquals(1, routes.routedResults());
        Assertions.assertEquals(1, routes.routedBackends());
        Assertions.assertEquals(TStatusCode.NOT_FOUND, routes.cancel(FIRST).getStatusCode());
    }

    // A newer registration that takes a result id over releases the addresses of the route the id left.
    @Test
    public void reregisteredResultReleasesOldRouteBackends() throws Exception {
        RemoteResultCancellation routes =
                new RemoteResultCancellation(() -> 0L, RemoteResultCancellation.MAX_ROUTED_RESULTS,
                        RemoteResultCancellation.MAX_ROUTED_BACKENDS);
        routes.register(QUERY, ImmutableList.of(FIRST), ImmutableList.of(FINISHED_BE, ACTIVE_BE), 120);
        routes.register(QUERY, ImmutableList.of(FIRST), ImmutableList.of(ACTIVE_BE), 120);
        Assertions.assertEquals(1, routes.routedResults());
        Assertions.assertEquals(1, routes.routedBackends());
        BackendServiceProxy proxy = BackendResultTestSupport.cancellingProxy(QUERY);
        try (MockedStatic<BackendServiceProxy> mocked = Mockito.mockStatic(BackendServiceProxy.class)) {
            mocked.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertEquals(TStatusCode.OK, routes.cancel(FIRST).getStatusCode());
        }
        Assertions.assertEquals(0, routes.routedBackends());
    }
}
