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

package org.apache.doris.arrowflight.protocol;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TokenManager;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.ConnectPoolTestSupport;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.ShowResultSetMetaData;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.protocol.BackendResult;
import org.apache.doris.qe.protocol.BackendResultTestSupport;
import org.apache.doris.qe.protocol.BackendResultTestSupport.Query;
import org.apache.doris.qe.protocol.FakeFlightProtocolAdapter;
import org.apache.doris.qe.protocol.RemoteResultCancellation;
import org.apache.doris.qe.protocol.ResultDelivery;
import org.apache.doris.qe.protocol.ResultTraits;
import org.apache.doris.resource.BackendSelection;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TResultSinkType;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * An Arrow Flight SQL session is a ConnectContext bound to a FlightProtocolAdapter. The adapter
 * owns what only that protocol has (result cache, the result left on the backends) and serializes
 * the session's commands, which gRPC does not do; the session is registered in the one connection
 * pool every protocol shares, which asks the adapter to release those on teardown.
 */
public class FlightProtocolAdapterTest {
    private boolean savedRunningUnitTest;

    @BeforeEach
    public void setUp() {
        savedRunningUnitTest = FeConstants.runningUnitTest;
        // ConnectContext.init() registers the session with Env unless running as a unit test.
        FeConstants.runningUnitTest = true;
    }

    @AfterEach
    public void tearDown() {
        FeConstants.runningUnitTest = savedRunningUnitTest;
        ConnectContext.remove();
    }

    private static ConnectContext flightSession() {
        // Registrable in the one pool: the pool files a session under its user and asks its Env
        // for the user's connection limit.
        ConnectContext ctx = ConnectPoolTestSupport.connection(ConnectPoolTestSupport.envAllowing(100),
                UserIdentity.ROOT, new FlightProtocolAdapter("test-peer-identity"));
        Mockito.when(ctx.getEnv().getTokenManager()).thenReturn(new TokenManager());
        return ctx;
    }

    private static void replaySigningToken(ConnectContext ctx) {
        ctx.getEnv().getTokenManager().replay(List.of(new TokenManager.TokenEntry("T1", "active")), "T1");
    }

    // The result of a query that this frontend dispatched, as the executor hands it over.
    private static BackendResult resultOf(Query query, boolean needsFrontend) {
        return BackendResultTestSupport.resultOf(query, new TUniqueId(31L, 1L), new TUniqueId(31L, 2L), needsFrontend);
    }

    // A command that blocks on a latch, run from a plain thread.
    private static void holdSession(FlightProtocolAdapter adapter, ConnectContext ctx,
            FlightProtocolAdapter.SessionAction<InterruptedException> command) {
        try {
            adapter.runCommand(ctx, command);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Runs a trivial command of the session from another thread and returns what it answered, or
    // rethrows what it failed with (UNAVAILABLE if the session was still held).
    private static String callFromAnotherThread(FlightProtocolAdapter adapter, ConnectContext ctx)
            throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            return executor.submit(() -> adapter.callCommand(ctx, () -> "ok")).get(10, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw (Exception) e.getCause();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testFlightSessionIsBoundToItsAdapter() {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);

        Assertions.assertEquals(ConnectType.ARROW_FLIGHT_SQL, ctx.getConnectType());
        Assertions.assertEquals(TResultSinkType.ARROW_FLIGHT_PROTOCOL, ctx.getResultSinkType());
        Assertions.assertEquals("test-peer-identity", adapter.sessionKey());
        Assertions.assertEquals(ResultDelivery.PULLED, adapter.resultDelivery());
        Assertions.assertNull(adapter.getRequestResult());

        // There is no MySQL side to such a session.
        Assertions.assertThrows(IllegalStateException.class, ctx::getMysqlChannel);
        Assertions.assertThrows(IllegalStateException.class, ctx::getCapability);
        // And a MySQL session has no Arrow Flight SQL side.
        Assertions.assertThrows(IllegalStateException.class, () -> FlightProtocolAdapter.of(new ConnectContext()));
    }

    // The tests of the kernel cannot see this adapter and use the stand-in, so the two have to agree.
    @Test
    public void testTheStandInOfTheKernelTestsAnswersLikeThisAdapter() throws Exception {
        ConnectContext ctx = flightSession();
        ctx.setRemoteIP("10.1.2.3");
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        FakeFlightProtocolAdapter standIn = new FakeFlightProtocolAdapter(adapter.sessionKey());

        Assertions.assertEquals(adapter.type(), standIn.type());
        Assertions.assertEquals(adapter.sessionKey(), standIn.sessionKey());
        Assertions.assertEquals(adapter.remoteHostPortString(ctx), standIn.remoteHostPortString(ctx));
        Assertions.assertEquals(adapter.canRetryQuery(ctx), standIn.canRetryQuery(ctx));
        for (Method trait : ResultTraits.class.getMethods()) {
            Assertions.assertEquals(trait.invoke(adapter), trait.invoke(standIn), trait.getName());
        }
    }

    @Test
    public void testSessionRegistersItsTraceIdInThePool() {
        ConnectScheduler scheduler = new ConnectScheduler(10, 10);
        ConnectContext ctx = flightSession();
        ctx.setConnectScheduler(scheduler);
        ctx.setTraceId("trace-1");
        TUniqueId queryId = new TUniqueId(1, 2);

        ctx.setQueryId(queryId);

        Assertions.assertEquals(DebugUtil.printId(queryId), scheduler.getQueryIdByTraceId("trace-1"));
    }

    @Test
    public void testKillUnregistersTheSessionFromThePool() {
        ConnectScheduler scheduler = new ConnectScheduler(10, 10);
        ConnectContext ctx = flightSession();
        ctx.setConnectScheduler(scheduler);
        scheduler.submit(ctx);
        Assertions.assertEquals(-1, scheduler.getConnectPoolMgr().registerConnection(ctx));
        Assertions.assertSame(ctx, scheduler.getContext(ctx.getConnectionId()));
        Assertions.assertSame(ctx, scheduler.getContextWithPeerIdentity(ctx.getProtocolAdapter().sessionKey()));

        ctx.kill(true);

        Assertions.assertTrue(ctx.isKilled());
        Assertions.assertNull(scheduler.getContext(ctx.getConnectionId()));
        Assertions.assertNull(scheduler.getContextWithPeerIdentity(ctx.getProtocolAdapter().sessionKey()));
    }

    // Every Flight session teardown path meets in the pool's unregisterConnection, which asks the
    // protocol to release what it holds: the channel-cached results first, then the query that the
    // backends still need this frontend for (tearDown), whether or not the session was ever registered.
    @Test
    public void testReleaseSessionClosesTheChannelAndTearsTheSessionDown() {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        Query deferred = Mockito.mock(Query.class);
        adapter.acceptBackendResult(ctx, resultOf(deferred, true));
        // A result the client never pulled: off-heap Arrow buffers the channel holds.
        adapter.getChannel().addOKResult("query-1", "SELECT 1");
        Assertions.assertEquals(1, adapter.getChannel().resultNum());
        Assertions.assertTrue(adapter.getChannel().getAllocatedMemory() > 0);

        ctx.releaseProtocolSession();

        // The channel's results are released with their buffers, and so is the deferred query.
        Assertions.assertEquals(0, adapter.getChannel().resultNum());
        Assertions.assertEquals(0, adapter.getChannel().getAllocatedMemory());
        Mockito.verify(deferred).release();
        // Idempotent: the second release finds nothing to do, throws nothing, and releases nothing twice.
        Assertions.assertDoesNotThrow(ctx::releaseProtocolSession);
        Mockito.verify(deferred, Mockito.times(1)).release();
    }

    // The query of a previous request failing to be released is not the failure of whoever ends it: the
    // next request starts as if nothing was, and a teardown goes on to the pool's bookkeeping.
    @Test
    public void testAFailingReleaseStopsNeitherTheNextRequestNorTheTeardown() {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        Query first = Mockito.mock(Query.class);
        Query second = Mockito.mock(Query.class);
        Mockito.doThrow(new RuntimeException("release failed")).when(first).release();
        Mockito.doThrow(new RuntimeException("release failed")).when(second).release();

        adapter.acceptBackendResult(ctx, resultOf(first, true));
        adapter.getChannel().addOKResult("query-1", "SELECT 1");
        Assertions.assertDoesNotThrow(adapter::beginRequest);
        Mockito.verify(first).release();
        Assertions.assertNull(adapter.getRequestResult());
        Assertions.assertEquals(0, adapter.getChannel().resultNum());

        adapter.acceptBackendResult(ctx, resultOf(second, true));
        Assertions.assertDoesNotThrow(ctx::releaseProtocolSession);
        Mockito.verify(second).release();
        Mockito.verify(first, Mockito.times(1)).release();
    }

    @Test
    public void testCommandsOfOneSessionRunOneAtATime() throws Exception {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);

        Thread first = new Thread(() -> holdSession(adapter, ctx, () -> {
            order.add("first:start");
            firstStarted.countDown();
            releaseFirst.await();
            order.add("first:end");
        }));
        first.start();
        Assertions.assertTrue(firstStarted.await(10, TimeUnit.SECONDS));

        Thread second = new Thread(() -> adapter.runCommand(ctx, () -> order.add("second")));
        second.start();
        // The second command has to wait for the first one, however long it takes.
        second.join(500);
        Assertions.assertTrue(second.isAlive());
        Assertions.assertEquals(Collections.singletonList("first:start"), order);

        releaseFirst.countDown();
        first.join(10_000);
        second.join(10_000);
        Assertions.assertEquals(Arrays.asList("first:start", "first:end", "second"), order);
    }

    @Test
    public void testCommandRunsWithItsSessionAsTheCurrentContext() {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);

        // With no current context, the thread is left clean afterwards ...
        ConnectContext.remove();
        adapter.runCommand(ctx, () -> Assertions.assertSame(ctx, ConnectContext.get()));
        Assertions.assertNull(ConnectContext.get());

        // ... and a previous one is put back.
        ConnectContext previous = new ConnectContext();
        previous.setThreadLocalInfo();
        Assertions.assertSame(ctx, adapter.callCommand(ctx, ConnectContext::get));
        Assertions.assertSame(previous, ConnectContext.get());
    }

    // A command of the session is activity of its client, whether or not it runs a statement:
    // wait_timeout starts over. What the last statement recorded is kept, though: a deferred query
    // of the session is finished later from that record.
    @Test
    public void testACommandIsActivityOfTheSession() throws Exception {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        ctx.setStartTime();
        ctx.updateReturnRows(7);
        ctx.getBackendSelectionProfile().recordQuerySelection(
                new BackendSelection.SelectionHint("group_a", BackendSelection.Mode.PREFER, "test"),
                BackendSelection.QuerySelectionResult.PREFERRED_HIT);
        long before = ctx.getStartTime();
        while (System.currentTimeMillis() <= before) {
            Thread.sleep(1);
        }

        adapter.runCommand(ctx, () -> { });

        Assertions.assertTrue(ctx.getStartTime() > before);
        Assertions.assertEquals(ctx.getStartTime(), ctx.getStartTimeInstant().toEpochMilli());
        Assertions.assertEquals(7, ctx.getReturnRows());
        Assertions.assertNotNull(ctx.getBackendSelectionProfile().getQuerySummary());
        // Starting a statement does drop the record, as it always did.
        ctx.setStartTime();
        Assertions.assertEquals(0, ctx.getReturnRows());
        Assertions.assertNull(ctx.getBackendSelectionProfile().getQuerySummary());
    }

    @Test
    public void testFailedCommandReleasesTheSession() throws Exception {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        ConnectContext.remove();

        // The command's own exception comes out unchanged, checked or not ...
        Assertions.assertThrows(IllegalStateException.class, () -> adapter.runCommand(ctx, () -> {
            throw new IllegalStateException("boom");
        }));
        Assertions.assertThrows(TException.class, () -> adapter.runCommand(ctx, () -> {
            throw new TException("boom");
        }));
        // ... the thread is clean, and the next command of the session is not blocked. That next
        // command runs on another thread: the lock is reentrant, so this thread would get through
        // even if the failed command had left the lock held.
        Assertions.assertNull(ConnectContext.get());
        ctx.getSessionVariable().setQueryTimeoutS(1);
        Assertions.assertEquals("ok", callFromAnotherThread(adapter, ctx));
    }

    @Test
    public void testAFlightSessionTakesNoResultProducedForAMysqlClient() {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);

        // The SQL cache and the master answer with MySQL packets; a FE-side result is untyped
        // Utf8; a short circuit has no Arrow result at either end; a failed attempt is only finished
        // before the next one starts when this frontend relays the rows.
        Assertions.assertFalse(adapter.supportsSqlCacheReplay());
        Assertions.assertFalse(adapter.canReplayForwardedQueryResult());
        Assertions.assertFalse(adapter.supportsFeSideResult());
        Assertions.assertFalse(ctx.supportHandleByFe());
        Assertions.assertFalse(adapter.supportsShortCircuitPointQuery());
        Assertions.assertFalse(adapter.canRetryQuery(ctx));

        // The master needs to know nothing about the client: its response is consumed here.
        TMasterOpRequest request = new TMasterOpRequest();
        adapter.fillForwardRequest(ctx, request);
        Assertions.assertFalse(request.isSetMysqlCapability());
        Assertions.assertFalse(request.isSetClientDeprecatedEOF());
        Assertions.assertFalse(request.isSetPrepareExecuteBuffer());
        Assertions.assertFalse(request.isSetCursorFetchRequested());
    }

    @Test
    public void testBeforeQueryRejectsMissingTokenUntilReplay() {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        adapter.beforeStatement(ctx);

        IllegalStateException error = Assertions.assertThrows(IllegalStateException.class,
                () -> adapter.beforeQuery(ctx));
        Assertions.assertEquals("Flight signing token is not ready", error.getMessage());

        replaySigningToken(ctx);
        adapter.beforeQuery(ctx);
    }

    @Test
    public void testWhereTheResultIsFollowsTheRequest() throws Exception {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        ShowResultSet resultSet = new ShowResultSet(
                ShowResultSetMetaData.builder().addColumn(new Column("c", ScalarType.createVarchar(20))).build(),
                Lists.<List<String>>newArrayList(Lists.newArrayList("v")));

        // A statement's result is on this frontend (a SHOW, a SET, an EXPLAIN) ...
        adapter.beginRequest();
        adapter.beforeStatement(ctx);
        ctx.setQueryId(new TUniqueId(2, 2));
        ctx.getResultSender().sendResultSet(resultSet, null, false);
        Assertions.assertNull(adapter.getRequestResult());
        Assertions.assertEquals(1, adapter.getChannel().resultNum());

        // ... unless a query was run for it on the backends: then the client pulls it from where the
        // executor says it is.
        adapter.beginRequest();
        Assertions.assertEquals(0, adapter.getChannel().resultNum());
        adapter.beforeStatement(ctx);
        Query query = Mockito.mock(Query.class);
        BackendResult result = resultOf(query, true);
        adapter.acceptBackendResult(ctx, result);
        Assertions.assertSame(result, adapter.getRequestResult());
        Assertions.assertEquals(0, adapter.getChannel().resultNum());

        // A new request drops everything the previous one left, wherever it is.
        adapter.getChannel().addOKResult("query-1", "SELECT 1");
        Mockito.verify(query, Mockito.never()).release();
        adapter.beginRequest();
        Mockito.verify(query).release();
        Assertions.assertEquals(0, adapter.getChannel().resultNum());
        Assertions.assertNull(adapter.getRequestResult());
    }

    // The end of a request releases its query, which the BEs go on with alone (#67503), and neither a
    // teardown nor a next request that comes later does so again. A query they still need this
    // frontend for (#62259) is left alone until one of those comes.
    @Test
    public void testTheEndOfARequestReleasesItsQueryUnlessTheBackendsNeedThisFrontend() {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        Query ordinary = Mockito.mock(Query.class);
        Query deferred = Mockito.mock(Query.class);

        adapter.beginRequest();
        BackendResult result = resultOf(ordinary, false);
        adapter.acceptBackendResult(ctx, result);
        Mockito.verify(ordinary, Mockito.never()).release();
        adapter.endRequest();
        Mockito.verify(ordinary).release();
        // The answer to the client is still made from it.
        Assertions.assertSame(result, adapter.getRequestResult());

        adapter.beginRequest();
        adapter.acceptBackendResult(ctx, resultOf(deferred, true));
        adapter.endRequest();
        Mockito.verify(deferred, Mockito.never()).release();
        // A command that is no request of the session, such as setting a session option, ends the same way.
        adapter.endRequest();
        Mockito.verify(deferred, Mockito.never()).release();

        adapter.beginRequest();
        Mockito.verify(deferred).release();
        ctx.releaseProtocolSession();
        Mockito.verify(ordinary, Mockito.times(1)).release();
        Mockito.verify(deferred, Mockito.times(1)).release();
    }

    // The session may be torn down while the command that ran a query is still making the answer from its
    // result. Unless the backends need this frontend for it, the query is that command's to release.
    @Test
    public void testTeardownLeavesAQueryToTheCommandThatIsAnswering() {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        Query ordinary = Mockito.mock(Query.class);

        adapter.beginRequest();
        adapter.acceptBackendResult(ctx, resultOf(ordinary, false));
        ctx.releaseProtocolSession();
        Mockito.verify(ordinary, Mockito.never()).release();

        adapter.endRequest();
        Mockito.verify(ordinary).release();
    }

    // The client reads a query's results from the BEs, so it can still hold a stream of the query open, and
    // close it early, after its session has started the next request or has been torn down.
    @Test
    public void testAQueryCanBeCancelledAfterTheNextRequestAndAfterTeardown() throws Exception {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        TUniqueId queryId = new TUniqueId(30L, 40L);
        TUniqueId readAfterNextRequest = new TUniqueId(30L, 41L);
        TUniqueId readAfterTeardown = new TUniqueId(30L, 42L);
        TNetworkAddress backend = new TNetworkAddress("127.0.0.1", 8002);
        BackendServiceProxy proxy = BackendResultTestSupport.cancellingProxy(queryId);
        try (MockedStatic<BackendServiceProxy> mocked = Mockito.mockStatic(BackendServiceProxy.class)) {
            mocked.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            for (TUniqueId resultId : ImmutableList.of(readAfterNextRequest, readAfterTeardown)) {
                RemoteResultCancellation.INSTANCE.register(queryId, ImmutableList.of(resultId),
                        ImmutableList.of(backend), 120);
                adapter.acceptBackendResult(ctx,
                        BackendResultTestSupport.resultOf(Mockito.mock(Query.class), queryId, resultId, true));
                if (resultId == readAfterNextRequest) {
                    adapter.beginRequest();
                } else {
                    ctx.releaseProtocolSession();
                }
                Assertions.assertEquals(TStatusCode.OK,
                        RemoteResultCancellation.INSTANCE.cancel(resultId).getStatusCode());
            }
            Mockito.verify(proxy, Mockito.times(2)).cancelPipelineXPlanFragmentAsync(Mockito.eq(backend),
                    Mockito.eq(queryId), Mockito.any());
        }
    }

    @Test
    public void testOnlyTheLastStatementOfARequestMayReturnAResult() throws Exception {
        ConnectContext ctx = flightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        ShowResultSet resultSet = new ShowResultSet(
                ShowResultSetMetaData.builder().addColumn(new Column("c", ScalarType.createVarchar(20))).build(),
                Lists.<List<String>>newArrayList(Lists.newArrayList("v")));

        // A statement without a result lets the request go on.
        adapter.beforeStatement(ctx);
        Assertions.assertTrue(adapter.finishStatement(ctx, executor, 0, 2));

        // A result produced by the last statement is fine ...
        ctx.setQueryId(new TUniqueId(1, 1));
        ctx.getResultSender().sendResultSet(resultSet, null, false);
        Assertions.assertTrue(adapter.finishStatement(ctx, executor, 1, 2));
        Assertions.assertNotEquals(MysqlStateType.ERR, ctx.getState().getStateType());

        // ... one produced earlier stops the request with the error the client will see. A result
        // cached on this frontend has nothing to cancel.
        Assertions.assertFalse(adapter.finishStatement(ctx, executor, 0, 2));
        Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
        Assertions.assertEquals(ErrorCode.ERR_ARROW_FLIGHT_SQL_MUST_ONLY_RESULT_STMT, ctx.getState().getErrorCode());
        Mockito.verify(executor, Mockito.never()).cancel(Mockito.any(Status.class));

        // A result left on the backends counts the same as one cached here: the FlightInfo of the
        // request describes exactly one result, so a query that is not the last statement stops the
        // request too, wherever its result is -- and the query, which nobody will pull from the
        // backends, is cancelled there rather than left to the BE's result buffer timer ...
        Query refused = Mockito.mock(Query.class);
        startStatementLeaving(refused, ctx);
        Assertions.assertEquals(0, adapter.getChannel().resultNum());
        Assertions.assertFalse(adapter.finishStatement(ctx, executor, 0, 2));
        Assertions.assertEquals(ErrorCode.ERR_ARROW_FLIGHT_SQL_MUST_ONLY_RESULT_STMT, ctx.getState().getErrorCode());
        ArgumentCaptor<Status> cancelReason = ArgumentCaptor.forClass(Status.class);
        Mockito.verify(refused).cancel(cancelReason.capture());
        Assertions.assertEquals(TStatusCode.CANCELLED, cancelReason.getValue().getErrorCode());
        // ... and as the last statement its result is the request's.
        Query last = Mockito.mock(Query.class);
        startStatementLeaving(last, ctx);
        Assertions.assertTrue(adapter.finishStatement(ctx, executor, 1, 2));
        Assertions.assertNotEquals(MysqlStateType.ERR, ctx.getState().getStateType());
        Mockito.verify(last, Mockito.never()).cancel(Mockito.any());
        // A query that failed produced no result, not even when it had handed one over: the request
        // stops with the query's own error, not with this one.
        startStatementLeaving(Mockito.mock(Query.class), ctx);
        ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "the query's own error");
        Assertions.assertTrue(adapter.finishStatement(ctx, executor, 0, 2));
        Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR, ctx.getState().getErrorCode());
    }

    // A request of the session up to where its first statement, a query, has run on the backends.
    private static void startStatementLeaving(Query query, ConnectContext ctx) {
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        adapter.beginRequest();
        ctx.getState().reset();
        adapter.beforeStatement(ctx);
        adapter.acceptBackendResult(ctx, resultOf(query, false));
    }

    // A request that fails after its query was dispatched (GetFlightInfo failed after planning) returns
    // no FlightInfo, so no DoGet will pull the result: the query is cancelled on the backends and
    // released, once, in that order. Failing to cancel it is no reason to keep it.
    @Test
    public void testAFailedRequestCancelsAndReleasesItsQuery() {
        for (boolean cancelFails : new boolean[] {false, true}) {
            ConnectContext ctx = flightSession();
            FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
            Status reason = new Status(TStatusCode.CANCELLED, "get flight info statement failed");
            Query deferred = Mockito.mock(Query.class);
            if (cancelFails) {
                Mockito.doThrow(new RuntimeException("cancel failed")).when(deferred).cancel(reason);
            }
            // Nothing was dispatched yet: nothing to give up.
            adapter.abandonRequest(reason);
            adapter.acceptBackendResult(ctx, resultOf(deferred, true));

            adapter.abandonRequest(reason);

            InOrder inOrder = Mockito.inOrder(deferred);
            inOrder.verify(deferred).cancel(reason);
            inOrder.verify(deferred).release();
            // Nothing left to take: a second call is a no-op, and so is the next request's.
            adapter.abandonRequest(reason);
            adapter.beginRequest();
            Mockito.verify(deferred, Mockito.times(1)).cancel(reason);
            Mockito.verify(deferred, Mockito.times(1)).release();
        }
    }

    // Session teardown (CloseSession, the bearer token's expiry, KILL, the timeout checker) does
    // not wait for the command that may be running: the command goes on, and its query may leave its
    // result after teardown looked for one. Nothing would ever release that query -- the session runs
    // no next request, the timeout checker no longer sees it -- so a torn-down session releases a
    // query that is left to it on the spot, and runs no further command.
    @Test
    public void testATornDownSessionReleasesAQueryThatIsLeftToItOnTheSpot() throws Exception {
        ConnectScheduler scheduler = new ConnectScheduler(10, 10);
        ConnectContext ctx = flightSession();
        ctx.setConnectScheduler(scheduler);
        scheduler.submit(ctx);
        Assertions.assertEquals(-1, scheduler.getConnectPoolMgr().registerConnection(ctx));
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        Query before = Mockito.mock(Query.class);
        Query late = Mockito.mock(Query.class);
        Query lateOrdinary = Mockito.mock(Query.class);
        CountDownLatch commandStarted = new CountDownLatch(1);
        CountDownLatch tornDown = new CountDownLatch(1);
        adapter.acceptBackendResult(ctx, resultOf(before, true));

        // A command of the session is running, and leaves the result of its query once the session is
        // gone. An ordinary one it still has to ask the backends about, and releases at its own end.
        Thread command = new Thread(() -> holdSession(adapter, ctx, () -> {
            commandStarted.countDown();
            tornDown.await();
            adapter.acceptBackendResult(ctx, resultOf(late, true));
            adapter.acceptBackendResult(ctx, resultOf(lateOrdinary, false));
        }));
        command.start();
        Assertions.assertTrue(commandStarted.await(10, TimeUnit.SECONDS));

        // Teardown (here KILL, the same unregisterConnection as CloseSession and token expiry) goes
        // through without waiting for the command ...
        ctx.kill(true);
        Assertions.assertNull(scheduler.getContext(ctx.getConnectionId()));
        Mockito.verify(before).release();
        Mockito.verify(late, Mockito.never()).release();

        // ... and what the command leaves afterwards is released by the command itself, once.
        tornDown.countDown();
        command.join(10_000);
        Assertions.assertFalse(command.isAlive());
        Mockito.verify(late).release();
        Mockito.verify(lateOrdinary, Mockito.never()).release();
        adapter.endRequest();
        Mockito.verify(lateOrdinary).release();
        adapter.tearDown();
        Mockito.verify(late, Mockito.times(1)).release();
        Mockito.verify(lateOrdinary, Mockito.times(1)).release();

        // A command that gets its turn after teardown does not run on the session, and leaves the
        // thread as it found it.
        ConnectContext.remove();
        FlightRuntimeException e = Assertions.assertThrows(FlightRuntimeException.class,
                () -> adapter.runCommand(ctx, () -> Assertions.fail("must not run on a torn-down session")));
        Assertions.assertEquals(FlightStatusCode.UNAUTHENTICATED, e.status().code());
        Assertions.assertTrue(e.status().description().contains("closed"), e.status().description());
        Assertions.assertNull(ConnectContext.get());
    }

    @Test
    public void testWaitingCommandGivesUpAfterTheQueryTimeout() throws Exception {
        ConnectContext ctx = flightSession();
        ctx.getSessionVariable().setQueryTimeoutS(1);
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        Thread holder = new Thread(() -> holdSession(adapter, ctx, () -> {
            started.countDown();
            release.await();
        }));
        holder.start();
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        try {
            FlightRuntimeException e = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> adapter.runCommand(ctx, () -> Assertions.fail("must not run concurrently")));
            Assertions.assertEquals(FlightStatusCode.UNAVAILABLE, e.status().code());
            Assertions.assertTrue(e.status().description().contains("still running"), e.status().description());
        } finally {
            release.countDown();
            holder.join(10_000);
        }
        // Once the first command is done, the session takes commands again.
        Assertions.assertEquals("ok", adapter.callCommand(ctx, () -> "ok"));
    }
}
