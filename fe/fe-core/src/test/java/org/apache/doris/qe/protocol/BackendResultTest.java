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
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.qe.protocol.BackendResultTestSupport.Query;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The contract of a {@link BackendResult}: its query is stopped at most once and released once, whoever asks for it
 * and in whatever order, and a query that has been released can still be stopped.
 */
public class BackendResultTest {
    private static final TUniqueId QUERY_ID = new TUniqueId(80L, 1L);
    private static final TUniqueId RESULT_ID = new TUniqueId(80L, 2L);
    private static final TNetworkAddress FIRST_BE = new TNetworkAddress("127.0.0.1", 8001);
    private static final TNetworkAddress SECOND_BE = new TNetworkAddress("127.0.0.1", 8002);
    private static final Status REASON = new Status(TStatusCode.CANCELLED, "nobody will pull the rows");

    private final Query query = Mockito.mock(Query.class);
    private final BackendResult result = BackendResultTestSupport.resultOf(query, QUERY_ID, RESULT_ID, true);
    private BackendServiceProxy backends;
    private MockedStatic<BackendServiceProxy> proxies;

    @BeforeEach
    public void setUp() throws Exception {
        backends = BackendResultTestSupport.cancellingProxy(QUERY_ID);
        proxies = Mockito.mockStatic(BackendServiceProxy.class);
        proxies.when(BackendServiceProxy::getInstance).thenReturn(backends);
        RemoteResultCancellation.INSTANCE.register(QUERY_ID, ImmutableList.of(RESULT_ID),
                ImmutableList.of(FIRST_BE, SECOND_BE), 120);
    }

    @AfterEach
    public void tearDown() {
        proxies.close();
    }

    // The coordinator knows what of the query still runs, so it goes first, and the backends are not told twice.
    @Test
    public void testAnOpenResultIsCancelledThroughItsCoordinator() throws Exception {
        result.cancel(REASON);

        Mockito.verify(query).cancel(REASON);
        verifyBackendsToldDirectly(0);
        verifyRouteIsGone();
        // Stopping the query does not release it.
        Mockito.verify(query, Mockito.never()).release();
        Assertions.assertTrue(result.isOpen());
    }

    @Test
    public void testAClosedResultIsCancelledOnEveryBackendDirectly() throws Exception {
        result.close();
        Assertions.assertFalse(result.isOpen());

        result.cancel(REASON);

        Mockito.verify(query, Mockito.never()).cancel(Mockito.any());
        verifyBackendsToldDirectly(1);
        verifyRouteIsGone();
    }

    @Test
    public void testTheBackendsAreToldDirectlyWhenTheCoordinatorFails() throws Exception {
        RuntimeException failure = new RuntimeException("injected cancel failure");
        Mockito.doThrow(failure).when(query).cancel(REASON);

        Assertions.assertSame(failure,
                Assertions.assertThrows(RuntimeException.class, () -> result.cancel(REASON)));

        verifyBackendsToldDirectly(1);
        verifyRouteIsGone();
        result.close();
        Mockito.verify(query).release();
    }

    @Test
    public void testCancelAndCloseTakeEffectOnce() throws Exception {
        result.cancel(REASON);
        result.cancel(new Status(TStatusCode.CANCELLED, "again"));
        result.close();
        result.close();
        result.cancel(REASON);

        Mockito.verify(query, Mockito.times(1)).cancel(Mockito.any());
        Mockito.verify(query, Mockito.times(1)).release();
        verifyBackendsToldDirectly(0);
    }

    // Whoever closes the result is told, and the next one to close it must not run into half a release again.
    @Test
    public void testAFailedReleaseIsReportedOnceAndNotRepeated() {
        RuntimeException failure = new RuntimeException("injected release failure");
        Mockito.doThrow(failure).when(query).release();

        Assertions.assertSame(failure, Assertions.assertThrows(RuntimeException.class, result::close));

        Assertions.assertFalse(result.isOpen());
        result.close();
        Mockito.verify(query, Mockito.times(1)).release();
    }

    @Test
    public void testConcurrentCallsTakeEffectOnce() throws Exception {
        ExecutorService callers = Executors.newFixedThreadPool(4);
        try {
            for (int round = 0; round < 500; round++) {
                AtomicInteger cancellations = new AtomicInteger();
                AtomicInteger releases = new AtomicInteger();
                // It has no route, so cancelling it after its release does nothing.
                BackendResult contended = new BackendResult(new TUniqueId(81L, round), ImmutableList.of(),
                        ImmutableList.of(), 0L, 0, true, reason -> cancellations.incrementAndGet(),
                        releases::incrementAndGet);
                CyclicBarrier start = new CyclicBarrier(4);
                List<Future<?>> calls = new ArrayList<>();
                for (int i = 0; i < 4; i++) {
                    Runnable call = i % 2 == 0 ? () -> contended.cancel(REASON) : contended::close;
                    calls.add(callers.submit(() -> {
                        start.await(10, TimeUnit.SECONDS);
                        call.run();
                        return null;
                    }));
                }
                for (Future<?> call : calls) {
                    call.get(10, TimeUnit.SECONDS);
                }
                Assertions.assertEquals(1, releases.get(), "round " + round);
                Assertions.assertTrue(cancellations.get() <= 1, "round " + round + ": " + cancellations);
            }
        } finally {
            callers.shutdownNow();
        }
    }

    // The timeout checker closes the results of all sessions on one thread, and the next request closes the previous
    // result before anything else: neither may be held up by a cancellation that takes its time.
    @Test
    public void testAPendingCancellationDoesNotHoldUpTheRelease() throws Exception {
        CountDownLatch cancelling = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        Mockito.doAnswer(invocation -> {
            cancelling.countDown();
            goOn.await();
            return null;
        }).when(query).cancel(REASON);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<?> cancellation = caller.submit(() -> result.cancel(REASON));
            Assertions.assertTrue(cancelling.await(10, TimeUnit.SECONDS));

            Assertions.assertTimeoutPreemptively(Duration.ofSeconds(10), result::close);

            Mockito.verify(query).release();
            goOn.countDown();
            cancellation.get(10, TimeUnit.SECONDS);
        } finally {
            goOn.countDown();
            caller.shutdownNow();
        }
    }

    // A session refers to its last result until its next request, which may never come. What the client was told stays
    // readable; the query's executor, with its plan and its coordinator, must not stay with it.
    @Test
    public void testAClosedResultKeepsNothingOfItsQuery() {
        result.close();

        Assertions.assertNull(Deencapsulation.getField(result, "canceller"));
        Assertions.assertNull(Deencapsulation.getField(result, "releaser"));
        Assertions.assertEquals(QUERY_ID, result.queryId());
        Assertions.assertEquals(RESULT_ID, result.parts().get(0).resultId());
    }

    private void verifyBackendsToldDirectly(int times) throws Exception {
        for (TNetworkAddress backend : ImmutableList.of(FIRST_BE, SECOND_BE)) {
            Mockito.verify(backends, Mockito.times(times))
                    .cancelPipelineXPlanFragmentAsync(backend, QUERY_ID, REASON);
        }
    }

    // No client pulls a cancelled result, so no backend can report an early close of its stream.
    private static void verifyRouteIsGone() {
        Assertions.assertEquals(TStatusCode.NOT_FOUND,
                RemoteResultCancellation.INSTANCE.cancel(RESULT_ID).getStatusCode());
    }
}
