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

package org.apache.doris.arrowflight;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter;
import org.apache.doris.arrowflight.results.FlightSqlChannel;
import org.apache.doris.arrowflight.sessions.FlightSessionsManager;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TokenManager;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.IncrWindowNotReadyException;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.mysql.authenticate.AuthenticateResponse;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectPoolTestSupport;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.ShowResultSetMetaData;
import org.apache.doris.qe.protocol.BackendResult;
import org.apache.doris.qe.protocol.BackendResultTestSupport;
import org.apache.doris.qe.protocol.BackendResultTestSupport.Query;
import org.apache.doris.qe.protocol.ClientRequest;
import org.apache.doris.qe.protocol.RemoteResultCancellation;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.apache.arrow.flight.ActionType;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.CloseSessionRequest;
import org.apache.arrow.flight.CloseSessionResult;
import org.apache.arrow.flight.ErrorFlightMetadata;
import org.apache.arrow.flight.FlightConstants;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightProducer.CallContext;
import org.apache.arrow.flight.FlightProducer.ServerStreamListener;
import org.apache.arrow.flight.FlightProducer.StreamListener;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.GetSessionOptionsRequest;
import org.apache.arrow.flight.GetSessionOptionsResult;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.SessionOptionValueFactory;
import org.apache.arrow.flight.SetSessionOptionsRequest;
import org.apache.arrow.flight.SetSessionOptionsResult;
import org.apache.arrow.flight.SetSessionOptionsResult.ErrorValue;
import org.apache.arrow.flight.sql.FlightSqlUtils;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionCreatePreparedStatementRequest;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionCreatePreparedStatementResult;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetCatalogs;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandPreparedStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.TicketStatementQuery;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class DorisFlightSqlProducerTest {

    private boolean prevRunningUnitTest;
    private boolean prevFeResultEmptyLocation;
    private boolean prevEnableTls;
    private String prevTlsExcludedProtocols;

    @Test
    public void testWindowNotReadyHasRetryableFlightStatusAndStableBusinessCode() {
        QueryState state = new QueryState();
        IncrWindowNotReadyException error = new IncrWindowNotReadyException(2000, 100, 1000);
        state.setError(error.getMysqlErrorCode(), error.getDetailMessage());
        FlightRuntimeException result = DorisFlightSqlProducer.queryFailure(state, state.getErrorMessage(), error);
        Assertions.assertEquals(FlightStatusCode.UNAVAILABLE, result.status().code());
        Assertions.assertEquals(Integer.toString(ErrorCode.ERR_INCR_WINDOW_NOT_READY.getCode()),
                result.status().metadata().get("doris-error-code"));
        Assertions.assertTrue(result.status().description().contains("requestedEndTimestampMs=2000"));
        Assertions.assertTrue(result.status().description().contains("retryAfterMs=1000"));
        state.setError(ErrorCode.ERR_UNKNOWN_ERROR, "other failure");
        Assertions.assertEquals(FlightStatusCode.INTERNAL,
                DorisFlightSqlProducer.queryFailure(state, "other failure", error).status().code());
    }

    @Test
    public void testGetFlightInfoPreservesBothWindowErrors() throws Exception {
        for (ErrorCode code : new ErrorCode[] {ErrorCode.ERR_INCR_WINDOW_NOT_READY,
                ErrorCode.ERR_INCR_VISIBLE_WAIT_TIMEOUT}) {
            QueryState state = new QueryState();
            IncrWindowNotReadyException error = new IncrWindowNotReadyException(code, "test reason",
                    2000, 3000, 100, 1000, 5000);
            state.setError(error.getMysqlErrorCode(), error.getDetailMessage());
            FlightRuntimeException failure = DorisFlightSqlProducer.queryFailure(state, state.getErrorMessage(), error);
            Assertions.assertEquals(FlightStatusCode.UNAVAILABLE, failure.status().code());
            Assertions.assertEquals(Integer.toString(code.getCode()), failure.status().metadata().get("doris-error-code"));
            Assertions.assertEquals(code.name(), failure.status().metadata().get("doris-error-name"));
            Assertions.assertTrue(failure.status().description().contains("currentTSO=3000"));
            Assertions.assertTrue(failure.status().description().contains("committedTSO=100"));
            Assertions.assertTrue(failure.status().description().contains("timeoutMs=5000"));
            Assertions.assertSame(failure, getFlightInfoFailure(failure));
        }
    }

    // A Flight status chosen by the session layer reaches the client as is, whatever it is: the
    // session's command lock (UNAVAILABLE), a closed session (UNAUTHENTICATED), a refused session
    // (RESOURCE_EXHAUSTED). Only a non-Flight failure is wrapped as INTERNAL.
    @Test
    public void testGetFlightInfoPassesOtherFlightErrorsThrough() throws Exception {
        for (CallStatus status : new CallStatus[] {CallStatus.INTERNAL, CallStatus.UNAVAILABLE,
                CallStatus.INVALID_ARGUMENT, CallStatus.UNAUTHENTICATED, CallStatus.RESOURCE_EXHAUSTED}) {
            FlightRuntimeException failure = status.withDescription("other flight failure").toRuntimeException();
            Assertions.assertSame(failure, getFlightInfoFailure(failure));
        }
    }

    @Test
    public void testGetFlightInfoPassesOtherBusinessErrorsThrough() throws Exception {
        ErrorFlightMetadata metadata = new ErrorFlightMetadata();
        metadata.insert("doris-error-code", Integer.toString(ErrorCode.ERR_UNKNOWN_ERROR.getCode()));
        FlightRuntimeException failure = CallStatus.UNAVAILABLE.withDescription("other business failure")
                .withMetadata(metadata).toRuntimeException();

        Assertions.assertSame(failure, getFlightInfoFailure(failure));
    }

    @Test
    public void testGetFlightInfoWrapsNonFlightErrors() throws Exception {
        RuntimeException failure = new RuntimeException("session lookup failed");
        FlightRuntimeException result = getFlightInfoFailure(failure);
        Assertions.assertEquals(FlightStatusCode.INTERNAL, result.status().code());
        Assertions.assertSame(failure, result.getCause());
        Assertions.assertEquals("get flight info statement failed, " + failure.getMessage(),
                result.status().description());
        Assertions.assertFalse(result.status().metadata().containsKey("doris-error-code"));
    }

    private FlightRuntimeException getFlightInfoFailure(RuntimeException failure) throws Exception {
        FlightSessionsManager sessionsManager = Mockito.mock(FlightSessionsManager.class);
        Mockito.when(sessionsManager.getConnectContext("token")).thenThrow(failure);
        CallContext callContext = Mockito.mock(CallContext.class);
        Mockito.when(callContext.peerIdentity()).thenReturn("token");
        try (DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessionsManager)) {
            CommandStatementQuery request = CommandStatementQuery.newBuilder().setQuery("select 1").build();
            return Assertions.assertThrows(FlightRuntimeException.class,
                    () -> producer.getFlightInfoStatement(request, callContext, FlightDescriptor.command(new byte[0])));
        }
    }

    @BeforeEach
    public void setUp() {
        // ConnectContext.init() only reaches Env when this is false; keep it true so the
        // context can be built without a running FE.
        prevRunningUnitTest = FeConstants.runningUnitTest;
        prevEnableTls = Config.enable_tls;
        prevTlsExcludedProtocols = Config.tls_excluded_protocols;
        FeConstants.runningUnitTest = true;
        prevFeResultEmptyLocation = Config.arrow_flight_fe_result_empty_location;
        Config.enable_tls = false;
        Config.tls_excluded_protocols = "";
    }

    @AfterEach
    public void tearDown() {
        FeConstants.runningUnitTest = prevRunningUnitTest;
        Config.arrow_flight_fe_result_empty_location = prevFeResultEmptyLocation;
        Config.enable_tls = prevEnableTls;
        Config.tls_excluded_protocols = prevTlsExcludedProtocols;
    }

    @Test
    public void testAdvertisedLocationUsesTlsWhenArrowFlightTlsIsEnabled() {
        Config.enable_tls = true;

        Assertions.assertEquals("grpc+tls",
                DorisFlightSqlProducer.createAdvertisedLocation("be.example.com", 8050).getUri().getScheme());
    }

    @Test
    public void testAdvertisedLocationUsesPlaintextWhenTlsIsDisabled() {
        Config.enable_tls = false;

        Assertions.assertEquals("grpc+tcp",
                DorisFlightSqlProducer.createAdvertisedLocation("be.example.com", 8050).getUri().getScheme());
    }

    @Test
    public void testAdvertisedLocationUsesPlaintextWhenArrowFlightTlsIsExcluded() {
        Config.enable_tls = true;
        Config.tls_excluded_protocols = "arrowflight";

        Assertions.assertEquals("grpc+tcp",
                DorisFlightSqlProducer.createAdvertisedLocation("be.example.com", 8050).getUri().getScheme());
    }

    /**
     * Regression test for the FE direct-memory leak in {@code createPreparedStatement}
     * (issue apache/doris#65305, fixed by PR #65311).
     *
     * <p>Before that fix, each prepare allocated a {@link org.apache.arrow.vector.VectorSchemaRoot}
     * via {@code FlightSqlChannel.createOneOneSchemaRoot("ResultMeta", ...)} and read only its
     * {@code Schema}, never closing the root, leaking one off-heap {@code VarCharVector} buffer per
     * prepare. Clients that frequently prepare statements exhaust {@code MaxDirectMemorySize} over time.
     *
     * <p>Prepare now advertises the analyzed result schema; that {@code ResultMeta} placeholder is left
     * for a statement whose schema only running it can tell, such as a request that sets a variable
     * before its query. This test drives {@code createPreparedStatement} for such statements against a
     * real {@link FlightSqlChannel} many times and asserts that each one gets the placeholder and the
     * channel's Arrow allocator holds zero bytes afterwards.
     */
    @Test
    public void createPreparedStatementDoesNotLeakChannelAllocator() throws Exception {
        // A real flight session context owns a real FlightSqlChannel (and thus a real Arrow allocator),
        // so allocator bookkeeping is exercised for real instead of mocked away.
        ConnectContext connectContext = new ConnectContext(new FlightProtocolAdapter("test-peer-identity"));
        FlightSqlChannel channel = FlightProtocolAdapter.of(connectContext).getChannel();
        Assertions.assertEquals(0L, channel.getAllocatedMemory(), "channel allocator should start empty");

        FlightSessionsManager sessionsManager = new FlightSessionsManager() {
            @Override
            public String openSession(AuthenticateResponse response, String remoteIp) {
                throw new UnsupportedOperationException("not exercised by this test");
            }

            @Override
            public ConnectContext getConnectContext(String peerIdentity) {
                return connectContext;
            }

            @Override
            public void closeConnectContext(String peerIdentity) {
                // not exercised by this test
            }
        };
        DorisFlightSqlProducer producer =
                new DorisFlightSqlProducer(Location.forGrpcInsecure("127.0.0.1", 9090), sessionsManager);

        CallContext callContext = Mockito.mock(CallContext.class);
        Mockito.when(callContext.peerIdentity()).thenReturn("test-peer-identity");

        final int rounds = 100;
        AtomicInteger errors = new AtomicInteger(0);
        try {
            // createPreparedStatement runs asynchronously and mutates a shared, non-thread-safe
            // ConnectContext, so drive it serially: each prepare completes before the next is issued.
            // The leak, if any, still accumulates on the single channel allocator across rounds.
            for (int i = 0; i < rounds; i++) {
                CountDownLatch finished = new CountDownLatch(1);
                StreamListener<Result> listener = new StreamListener<Result>() {
                    @Override
                    public void onNext(Result val) {
                        try {
                            ByteString dataset = Any.parseFrom(val.getBody())
                                    .unpack(ActionCreatePreparedStatementResult.class).getDatasetSchema();
                            Schema schema = MessageSerializer.deserializeSchema(new ReadChannel(
                                    Channels.newChannel(new ByteArrayInputStream(dataset.toByteArray()))));
                            if (!"ResultMeta".equals(schema.getFields().get(0).getName())) {
                                errors.incrementAndGet();
                            }
                        } catch (Exception e) {
                            errors.incrementAndGet();
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        errors.incrementAndGet();
                        finished.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        finished.countDown();
                    }
                };
                ActionCreatePreparedStatementRequest request = ActionCreatePreparedStatementRequest.newBuilder()
                        .setQuery("set @id = " + i + "; select * from t where id = @id").build();
                producer.createPreparedStatement(request, callContext, listener);
                Assertions.assertTrue(finished.await(30, TimeUnit.SECONDS), "createPreparedStatement #" + i + " did not finish in time");
            }

            // Guard against a false pass: if a prepare failed before reaching the placeholder, no buffer
            // would be leaked and the memory assertion below could not detect a regression.
            Assertions.assertEquals(0, errors.get(),
                    "every createPreparedStatement call should answer with the placeholder schema");
            // Every temporary VectorSchemaRoot must have been closed, so the channel's Arrow allocator
            // is back to zero. Reverting the fix leaves `rounds` ResultMeta buffers allocated here.
            Assertions.assertEquals(0L, channel.getAllocatedMemory(), "createPreparedStatement leaked off-heap memory in the channel allocator");
        } finally {
            producer.close();
        }
    }

    private static ConnectContext backendResultContext() {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("token"));
        Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(env.getClusterId()).thenReturn(42);
        Mockito.when(env.getTokenManager().getSnapshot()).thenReturn(new TokenManager.Snapshot(
                List.of(new TokenManager.TokenEntry("T1", "active"), new TokenManager.TokenEntry("T2", "pending")),
                "T1"));
        ctx.setEnv(env);
        return ctx;
    }

    // Arrow Flight SQL keeps the coordinator of a query that the backends still need this frontend for
    // alive across GetFlightInfo -> DoGet (see #62259): executeAndSendResult() leaves its result, still
    // open, with the session right after submitting it to the BE. GetFlightInfo then still has to fetch
    // the Arrow schema from the BE. If that fetch fails (timeout / non-OK / empty / mismatched schema /
    // RPC error), no FlightInfo is returned, so no DoGet will ever pull this query's results. The query
    // must be released on this error path; otherwise its external-table batch SplitSource, query queue
    // slot and query registration leak until the next query starts or the connection is torn down.
    @Test
    public void testGetFlightInfoReleasesDeferredQueryWhenSchemaFetchFails() throws Exception {
        ConnectContext ctx = Mockito.spy(backendResultContext());

        // Stands in for the just-planned external-table query whose results DoGet would pull from BE.
        Query deferred = Mockito.mock(Query.class);

        FlightSessionsManager sessionsManager = Mockito.mock(FlightSessionsManager.class);
        Mockito.when(sessionsManager.getConnectContext(Mockito.anyString())).thenReturn(ctx);

        CallContext callContext = Mockito.mock(CallContext.class);
        Mockito.when(callContext.peerIdentity()).thenReturn("token");

        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessionsManager);
        try (MockedConstruction<FlightSqlConnectProcessor> mocked = Mockito.mockConstruction(
                FlightSqlConnectProcessor.class, (mock, context) -> {
                    // handleQuery plans + submits to BE and leaves the result open, exactly as
                    // executeAndSendResult() does for an Arrow Flight external-table scan.
                    Mockito.doAnswer(invocation -> {
                        FlightProtocolAdapter.of(ctx).acceptBackendResult(ctx, BackendResultTestSupport.resultOf(
                                deferred, new TUniqueId(74L, 1L), new TUniqueId(74L, 2L), true));
                        return null;
                    }).when(mock).handleQuery(Mockito.anyString());
                    // The Arrow schema fetch fails after the query was already submitted.
                    Mockito.doThrow(new RuntimeException("fetch arrow flight schema timeout"))
                            .when(mock).fetchArrowFlightSchema(Mockito.any(), Mockito.anyInt());
                })) {
            CommandStatementQuery request = CommandStatementQuery.newBuilder().setQuery("select 1").build();
            FlightDescriptor descriptor = FlightDescriptor.command(new byte[0]);

            try {
                producer.getFlightInfoStatement(request, callContext, descriptor);
                Assertions.fail("expected the schema fetch failure to propagate as a CallStatus");
            } catch (Throwable expected) {
                // GetFlightInfo is expected to fail; the point of the test is what happens to the
                // deferred query, not the thrown status itself.
            }

            // The failed query is released on the error path instead of leaking until the next query /
            // connection teardown.
            Mockito.verify(deferred).release();

            // And a later teardown does not release it again.
            FlightProtocolAdapter.of(ctx).tearDown();
            Mockito.verify(deferred, Mockito.times(1)).release();
        } finally {
            producer.close();
        }
    }

    // Runs a GetFlightInfo whose query leaves its result on the BEs with a cancellation route to the given BEs,
    // as StmtExecutor does, and whose Arrow schema fetch then fails.
    private static void failSchemaFetchAfterRouting(Query query, TUniqueId queryId, TUniqueId resultId,
            boolean needsFrontend, List<TNetworkAddress> backends) throws Exception {
        ConnectContext ctx = backendResultContext();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessionsOf(ctx));
        try (MockedConstruction<FlightSqlConnectProcessor> mocked = Mockito.mockConstruction(
                FlightSqlConnectProcessor.class, (mock, context) -> {
                    Mockito.doAnswer(invocation -> {
                        RemoteResultCancellation.INSTANCE.register(queryId, ImmutableList.of(resultId),
                                backends, 120);
                        adapter.acceptBackendResult(ctx,
                                BackendResultTestSupport.resultOf(query, queryId, resultId, needsFrontend));
                        return null;
                    }).when(mock).handleQuery(Mockito.anyString());
                    Mockito.doThrow(new RuntimeException("fetch arrow flight schema timeout"))
                            .when(mock).fetchArrowFlightSchema(Mockito.any(), Mockito.anyInt());
                    // What the real processor does first, before the producer deals with the failure.
                    Mockito.doAnswer(invocation -> {
                        adapter.endRequest();
                        return null;
                    }).when(mock).close();
                })) {
            CommandStatementQuery request = CommandStatementQuery.newBuilder().setQuery("select 1").build();
            Assertions.assertThrows(FlightRuntimeException.class,
                    () -> producer.getFlightInfoStatement(request, callOf("token"),
                            FlightDescriptor.command(new byte[0])));
        } finally {
            producer.close();
        }
    }

    // When a GetFlightInfo fails after its query registered the query's cancellation route, no ticket names the
    // query's results, so no BE can report an early close of them, and the route must go now instead of staying
    // until the query's timeout. An ordinary query has closed its coordinator already, so nothing else would
    // cancel it before the BE's result buffer timer ends it: the route does, on every BE of the query.
    @Test
    public void testGetFlightInfoCancelsQueryAndDropsRouteWhenSchemaFetchFails() throws Exception {
        TUniqueId queryId = new TUniqueId(70L, 1L);
        TUniqueId resultId = new TUniqueId(70L, 2L);
        TNetworkAddress resultBackend = new TNetworkAddress("127.0.0.1", 8001);
        TNetworkAddress otherBackend = new TNetworkAddress("127.0.0.1", 8002);
        Query ordinary = Mockito.mock(Query.class);
        try (MockedStatic<BackendServiceProxy> proxy = Mockito.mockStatic(BackendServiceProxy.class)) {
            BackendServiceProxy cancelling = BackendResultTestSupport.cancellingProxy(queryId);
            proxy.when(BackendServiceProxy::getInstance).thenReturn(cancelling);
            failSchemaFetchAfterRouting(ordinary, queryId, resultId, false,
                    ImmutableList.of(resultBackend, otherBackend));
            Mockito.verify(cancelling).cancelPipelineXPlanFragmentAsync(Mockito.eq(resultBackend),
                    Mockito.eq(queryId), Mockito.any());
            Mockito.verify(cancelling).cancelPipelineXPlanFragmentAsync(Mockito.eq(otherBackend),
                    Mockito.eq(queryId), Mockito.any());
            Mockito.verify(ordinary, Mockito.never()).cancel(Mockito.any());
            Mockito.verify(ordinary, Mockito.times(1)).release();
            Assertions.assertEquals(TStatusCode.NOT_FOUND,
                    RemoteResultCancellation.INSTANCE.cancel(resultId).getStatusCode());
        }
    }

    // A deferred query of that failed GetFlightInfo is cancelled through its coordinator, which is still open, and
    // not a second time through its route; its route goes all the same.
    @Test
    public void testGetFlightInfoLeavesDeferredQueryToItsCoordinator() throws Exception {
        TUniqueId queryId = new TUniqueId(72L, 1L);
        TUniqueId resultId = new TUniqueId(72L, 2L);
        Query deferred = Mockito.mock(Query.class);
        try (MockedStatic<BackendServiceProxy> proxy = Mockito.mockStatic(BackendServiceProxy.class)) {
            BackendServiceProxy cancelling = BackendResultTestSupport.cancellingProxy(queryId);
            proxy.when(BackendServiceProxy::getInstance).thenReturn(cancelling);
            failSchemaFetchAfterRouting(deferred, queryId, resultId, true,
                    ImmutableList.of(new TNetworkAddress("127.0.0.1", 8001)));
            Mockito.verify(deferred).cancel(Mockito.any(Status.class));
            Mockito.verify(deferred).release();
            Mockito.verify(cancelling, Mockito.never())
                    .cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.any(), Mockito.any());
            Assertions.assertEquals(TStatusCode.NOT_FOUND,
                    RemoteResultCancellation.INSTANCE.cancel(resultId).getStatusCode());
        }
    }

    // A request that fails before it begins, as an empty query does, finds the previous request's result on the
    // session. A client may still be pulling it, so the way to its backends stays for an early close. Only a
    // query that this frontend still holds is given up, as the next request would do in any case.
    @Test
    public void testFailedRequestKeepsPreviousRequestRoute() throws Exception {
        for (boolean needsFrontend : new boolean[] {false, true}) {
            TUniqueId queryId = new TUniqueId(71L, 1L);
            TUniqueId resultId = new TUniqueId(71L, 2L);
            ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("token"));
            Query previous = Mockito.mock(Query.class);
            FlightProtocolAdapter.of(ctx).acceptBackendResult(ctx,
                    BackendResultTestSupport.resultOf(previous, queryId, resultId, needsFrontend));
            FlightProtocolAdapter.of(ctx).endRequest();
            RemoteResultCancellation.INSTANCE.register(queryId, ImmutableList.of(resultId),
                    ImmutableList.of(new TNetworkAddress("127.0.0.1", 8001)), 120);
            DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                    Location.forGrpcInsecure("127.0.0.1", 9090), sessionsOf(ctx));
            try (MockedStatic<BackendServiceProxy> proxy = Mockito.mockStatic(BackendServiceProxy.class)) {
                BackendServiceProxy cancelling = BackendResultTestSupport.cancellingProxy(queryId);
                proxy.when(BackendServiceProxy::getInstance).thenReturn(cancelling);
                CommandStatementQuery request = CommandStatementQuery.newBuilder().setQuery("").build();
                Assertions.assertThrows(FlightRuntimeException.class,
                        () -> producer.getFlightInfoStatement(request, callOf("token"),
                                FlightDescriptor.command(new byte[0])));
                Mockito.verify(cancelling, Mockito.never())
                        .cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.any(), Mockito.any());
                Mockito.verify(previous, Mockito.times(needsFrontend ? 1 : 0)).cancel(Mockito.any());
                Mockito.verify(previous, Mockito.times(1)).release();
                Assertions.assertEquals(needsFrontend ? TStatusCode.NOT_FOUND : TStatusCode.OK,
                        RemoteResultCancellation.INSTANCE.cancel(resultId).getStatusCode());
            } finally {
                producer.close();
            }
        }
    }

    /** What a session action answered: the values it sent, whether it completed, what it failed with. */
    private static class Answer<T> implements StreamListener<T> {
        final List<T> values = new ArrayList<>();
        Throwable error;
        boolean completed;

        @Override
        public void onNext(T val) {
            values.add(val);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {
            completed = true;
        }

        T single() {
            Assertions.assertNull(error, "the action failed: " + error);
            Assertions.assertTrue(completed, "the action did not complete");
            Assertions.assertEquals(1, values.size(), "the action answered " + values);
            return values.get(0);
        }
    }

    @Test
    public void testParameterUploadChecksPreparedHandle() throws Exception {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("token"));
        CommandPreparedStatementQuery command = CommandPreparedStatementQuery.newBuilder()
                .setPreparedStatementHandle(ByteString.copyFromUtf8("token:missing")).build();
        FlightStream stream = Mockito.mock(FlightStream.class);
        Answer<PutResult> answer = new Answer<>();
        try (DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessionsOf(ctx))) {
            producer.acceptPutPreparedStatementQuery(command, callOf("token"), stream, answer).run();
            Assertions.assertEquals(FlightStatusCode.NOT_FOUND,
                    ((FlightRuntimeException) answer.error).status().code());
            Mockito.verifyNoInteractions(stream);
        } finally {
            FlightProtocolAdapter.of(ctx).getChannel().close();
        }
    }

    private static FlightSessionsManager sessionsOf(ConnectContext ctx) {
        FlightSessionsManager sessionsManager = Mockito.mock(FlightSessionsManager.class);
        Mockito.when(sessionsManager.getConnectContext(Mockito.anyString())).thenReturn(ctx);
        return sessionsManager;
    }

    private static CallContext callOf(String peerIdentity) {
        CallContext callContext = Mockito.mock(CallContext.class);
        Mockito.when(callContext.peerIdentity()).thenReturn(peerIdentity);
        return callContext;
    }

    // The session options are answered through the listener, one result and a completion; the
    // per-option outcomes are inside that result, see FlightSessionOptionsTest for what they are.
    @Test
    public void testSessionOptionsAreAnsweredThroughTheListener() throws Exception {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("token"));
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessionsOf(ctx));
        try {
            Answer<GetSessionOptionsResult> got = new Answer<>();
            producer.getSessionOptions(new GetSessionOptionsRequest(), callOf("token"), got);
            GetSessionOptionsResult options = got.single();
            Assertions.assertEquals(SessionOptionValueFactory.makeSessionOptionValue("internal"),
                    options.getSessionOptions().get(FlightSessionOptions.CATALOG));
            Assertions.assertEquals(SessionOptionValueFactory.makeSessionOptionValue(""),
                    options.getSessionOptions().get(FlightSessionOptions.SCHEMA));
            Assertions.assertEquals(SessionOptionValueFactory.makeSessionOptionValue(
                    String.valueOf(ctx.getSessionVariable().getWaitTimeoutS())),
                    options.getSessionOptions().get("wait_timeout"));

            Answer<SetSessionOptionsResult> set = new Answer<>();
            producer.setSessionOptions(new SetSessionOptionsRequest(ImmutableMap.of(
                    "no_such_variable", SessionOptionValueFactory.makeSessionOptionValue("1"))), callOf("token"), set);
            Assertions.assertEquals(ImmutableMap.of("no_such_variable",
                    new SetSessionOptionsResult.Error(ErrorValue.INVALID_NAME)), set.single().getErrors());

            Answer<SetSessionOptionsResult> nothing = new Answer<>();
            producer.setSessionOptions(new SetSessionOptionsRequest(ImmutableMap.of()), callOf("token"), nothing);
            Assertions.assertFalse(nothing.single().hasErrors());
        } finally {
            producer.close();
        }
    }

    // A session action is a command of the session like any other: while another command holds the
    // session, it waits for it and then gives up with UNAVAILABLE rather than touching the context.
    @Test
    public void testSessionOptionsWaitForTheRunningCommand() throws Exception {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("token"));
        ctx.getSessionVariable().setQueryTimeoutS(1);
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessionsOf(ctx));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread holder = new Thread(() -> {
            try {
                adapter.runCommand(ctx, () -> {
                    started.countDown();
                    release.await();
                });
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        holder.start();
        try {
            Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
            Answer<SetSessionOptionsResult> set = new Answer<>();
            producer.setSessionOptions(new SetSessionOptionsRequest(ImmutableMap.of(
                    "query_timeout", SessionOptionValueFactory.makeSessionOptionValue(5L))), callOf("token"), set);
            Assertions.assertTrue(set.values.isEmpty());
            Assertions.assertFalse(set.completed);
            Assertions.assertInstanceOf(FlightRuntimeException.class, set.error);
            Assertions.assertEquals(FlightStatusCode.UNAVAILABLE, ((FlightRuntimeException) set.error).status().code());
            Assertions.assertEquals(1, ctx.getSessionVariable().getQueryTimeoutS());

            Answer<GetSessionOptionsResult> got = new Answer<>();
            producer.getSessionOptions(new GetSessionOptionsRequest(), callOf("token"), got);
            Assertions.assertInstanceOf(FlightRuntimeException.class, got.error);
            Assertions.assertEquals(FlightStatusCode.UNAVAILABLE, ((FlightRuntimeException) got.error).status().code());
        } finally {
            release.countDown();
            holder.join(10_000);
            producer.close();
        }
    }

    // A session option action is activity of the session's client, whether or not it runs a
    // statement: reading the options, setting none, setting only ones that are refused before any
    // statement runs, all start wait_timeout over.
    @Test
    public void testSessionOptionActionsKeepTheSessionAlive() throws Exception {
        ConnectContext ctx = ConnectPoolTestSupport.connection(ConnectPoolTestSupport.envAllowing(100),
                UserIdentity.ROOT, new FlightProtocolAdapter("token"));
        ConnectScheduler scheduler = new ConnectScheduler(10, 10);
        ctx.setConnectScheduler(scheduler);
        scheduler.submit(ctx);
        Assertions.assertEquals(-1, scheduler.getConnectPoolMgr().registerConnection(ctx));
        ctx.setCommand(ClientRequest.IDLE);
        ctx.setStartTime();
        long waitTimeoutMs = ctx.getSessionVariable().getWaitTimeoutS() * 1000L;
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessionsOf(ctx));
        try {
            List<Runnable> actions = ImmutableList.of(
                    () -> {
                        Answer<GetSessionOptionsResult> got = new Answer<>();
                        producer.getSessionOptions(new GetSessionOptionsRequest(), callOf("token"), got);
                        got.single();
                    },
                    () -> {
                        Answer<SetSessionOptionsResult> set = new Answer<>();
                        producer.setSessionOptions(new SetSessionOptionsRequest(ImmutableMap.of()), callOf("token"), set);
                        Assertions.assertFalse(set.single().hasErrors());
                    },
                    () -> {
                        Answer<SetSessionOptionsResult> set = new Answer<>();
                        producer.setSessionOptions(new SetSessionOptionsRequest(ImmutableMap.of(
                                "no_such_variable", SessionOptionValueFactory.makeSessionOptionValue("1"),
                                "net_buffer_length", SessionOptionValueFactory.makeSessionOptionValue("1"))),
                                callOf("token"), set);
                        Assertions.assertEquals(2, set.single().getErrors().size());
                    });
            for (Runnable action : actions) {
                long before = ctx.getStartTime();
                // One tick of the clock, so that the refresh is visible.
                while (System.currentTimeMillis() <= before) {
                    Thread.sleep(1);
                }
                action.run();
                long after = ctx.getStartTime();
                Assertions.assertTrue(after > before, "the action did not count as activity");
                Assertions.assertEquals(ClientRequest.IDLE, ctx.getCommand());
                // Idle since the action, not since before it: alive at the boundary counted from
                // the action ...
                ctx.checkTimeout(before + waitTimeoutMs + 1);
                Assertions.assertFalse(ctx.isKilled());
                ctx.checkTimeout(after + waitTimeoutMs);
                Assertions.assertFalse(ctx.isKilled());
            }
            // ... and gone past it, as any idle session.
            ctx.checkTimeout(ctx.getStartTime() + waitTimeoutMs + 1);
            Assertions.assertTrue(ctx.isKilled());
        } finally {
            producer.close();
        }
    }

    // ListActions answers what this producer implements, the session actions included, and nothing
    // it would answer UNIMPLEMENTED.
    @Test
    public void testListActionsNamesTheImplementedActions() throws Exception {
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), Mockito.mock(FlightSessionsManager.class));
        try {
            Answer<ActionType> listed = new Answer<>();
            producer.listActions(callOf("token"), listed);
            Assertions.assertNull(listed.error);
            Assertions.assertTrue(listed.completed);
            Assertions.assertEquals(DorisFlightSqlProducer.SUPPORTED_ACTIONS, listed.values);
            Set<String> types = listed.values.stream().map(ActionType::getType).collect(Collectors.toSet());
            Assertions.assertTrue(types.contains(FlightConstants.SET_SESSION_OPTIONS.getType()));
            Assertions.assertTrue(types.contains(FlightConstants.GET_SESSION_OPTIONS.getType()));
            Assertions.assertTrue(types.contains(FlightConstants.CLOSE_SESSION.getType()));
            Assertions.assertTrue(types.contains(FlightSqlUtils.FLIGHT_SQL_CREATE_PREPARED_STATEMENT.getType()));
            Assertions.assertTrue(types.contains(FlightSqlUtils.FLIGHT_SQL_CLOSE_PREPARED_STATEMENT.getType()));
            Assertions.assertFalse(types.contains(FlightSqlUtils.FLIGHT_SQL_BEGIN_TRANSACTION.getType()));
            Assertions.assertFalse(types.contains(FlightSqlUtils.FLIGHT_SQL_CANCEL_QUERY.getType()));
            Assertions.assertFalse(types.contains(FlightConstants.CANCEL_FLIGHT_INFO.getType()));
        } finally {
            producer.close();
        }
    }

    // CloseSession invalidates the session's bearer token (which unregisters its context) and
    // answers CLOSED; when that fails it answers the failure and nothing else.
    @Test
    public void testCloseSessionInvalidatesTheTokenAndAnswersOnce() throws Exception {
        FlightSessionsManager sessionsManager = Mockito.mock(FlightSessionsManager.class);
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessionsManager);
        try {
            Answer<CloseSessionResult> closed = new Answer<>();
            producer.closeSession(new CloseSessionRequest(), callOf("token"), closed);
            Assertions.assertEquals(CloseSessionResult.Status.CLOSED, closed.single().getStatus());
            Mockito.verify(sessionsManager).closeConnectContext("token");

            Mockito.doThrow(new IllegalStateException("pool is gone")).when(sessionsManager)
                    .closeConnectContext("other-token");
            Answer<CloseSessionResult> failed = new Answer<>();
            producer.closeSession(new CloseSessionRequest(), callOf("other-token"), failed);
            Assertions.assertTrue(failed.values.isEmpty(), "answered " + failed.values + " after failing");
            Assertions.assertFalse(failed.completed);
            Assertions.assertInstanceOf(FlightRuntimeException.class, failed.error);
            Assertions.assertEquals(FlightStatusCode.INTERNAL, ((FlightRuntimeException) failed.error).status().code());
        } finally {
            producer.close();
        }
    }

    private static final Location THIS_FE = Location.forGrpcInsecure("doris-fe-0.doris-fe.svc.cluster.local", 8040);

    private static FlightEndpoint onlyEndpoint(FlightInfo info) {
        Assertions.assertEquals(1, info.getEndpoints().size(), "endpoints " + info.getEndpoints());
        return info.getEndpoints().get(0);
    }

    // A metadata request is answered by this FE at DoGet, for the session that presents the ticket. By
    // default its endpoint names this FE's own address; with arrow_flight_fe_result_empty_location it
    // carries no location, which a client redeems on the connection that issued the ticket. The
    // setting is read per request: the same producer follows a change between two requests, both
    // ways, and the ticket does not change.
    @Test
    public void testMetadataResultEndpointFollowsTheSettingPerRequest() throws Exception {
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(THIS_FE,
                Mockito.mock(FlightSessionsManager.class));
        try {
            CommandGetCatalogs request = CommandGetCatalogs.getDefaultInstance();
            FlightDescriptor descriptor = FlightDescriptor.command(Any.pack(request).toByteArray());

            Config.arrow_flight_fe_result_empty_location = false;
            FlightEndpoint byAddress = onlyEndpoint(producer.getFlightInfoCatalogs(request, callOf("token"),
                    descriptor));
            Assertions.assertEquals(ImmutableList.of(THIS_FE), byAddress.getLocations());

            Config.arrow_flight_fe_result_empty_location = true;
            FlightEndpoint noLocation = onlyEndpoint(producer.getFlightInfoCatalogs(request, callOf("token"),
                    descriptor));
            Assertions.assertTrue(noLocation.getLocations().isEmpty(), "locations " + noLocation.getLocations());
            Assertions.assertEquals(byAddress.getTicket(), noLocation.getTicket());

            Config.arrow_flight_fe_result_empty_location = false;
            Assertions.assertEquals(ImmutableList.of(THIS_FE),
                    onlyEndpoint(producer.getFlightInfoCatalogs(request, callOf("token"), descriptor)).getLocations());
        } finally {
            producer.close();
        }
    }

    // A statement answered with a status (USE, SET): the processor caches no result, so the producer
    // synthesizes the status row in the session on this FE. Its endpoint follows the setting the same way.
    @Test
    public void testFrontendAnsweredStatementEndpointFollowsTheSetting() throws Exception {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("token"));
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(THIS_FE, sessionsOf(ctx));
        try (MockedConstruction<FlightSqlConnectProcessor> mocked = Mockito.mockConstruction(
                FlightSqlConnectProcessor.class)) {
            CommandStatementQuery request = CommandStatementQuery.newBuilder().setQuery("use db1").build();
            FlightDescriptor descriptor = FlightDescriptor.command(new byte[0]);

            Config.arrow_flight_fe_result_empty_location = true;
            FlightEndpoint noLocation = onlyEndpoint(producer.getFlightInfoStatement(request, callOf("token"),
                    descriptor));
            Assertions.assertTrue(noLocation.getLocations().isEmpty(), "locations " + noLocation.getLocations());

            Config.arrow_flight_fe_result_empty_location = false;
            Assertions.assertEquals(ImmutableList.of(THIS_FE),
                    onlyEndpoint(producer.getFlightInfoStatement(request, callOf("token"), descriptor)).getLocations());
        } finally {
            producer.close();
            FlightProtocolAdapter.of(ctx).getChannel().close();
        }
    }

    // A statement that caches its own result (SHOW, EXPLAIN): the processor leaves one result on the
    // session's channel under the statement's query id, and the producer serves it from there. Its
    // endpoint follows the setting like the status row does.
    @Test
    public void testCachedShowResultEndpointFollowsTheSetting() throws Exception {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("token"));
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(THIS_FE, sessionsOf(ctx));
        try (MockedConstruction<FlightSqlConnectProcessor> mocked = Mockito.mockConstruction(
                FlightSqlConnectProcessor.class, (mock, context) -> {
                    Mockito.doAnswer(invocation -> {
                        ctx.getState().reset();
                        FlightProtocolAdapter.of(ctx).beforeStatement(ctx);
                        ShowResultSetMetaData.Builder header = ShowResultSetMetaData.builder();
                        header.addColumn(new Column("Database", Type.STRING));
                        ctx.setQueryId(new TUniqueId(48, 1));
                        FlightProtocolAdapter.of(ctx).getChannel().addResult(DebugUtil.printId(ctx.queryId()),
                                invocation.getArgument(0), new ShowResultSet(header.build(), Collections.emptyList()));
                        return null;
                    }).when(mock).handleQuery(Mockito.anyString());
                })) {
            CommandStatementQuery request = CommandStatementQuery.newBuilder().setQuery("show databases").build();
            FlightDescriptor descriptor = FlightDescriptor.command(new byte[0]);

            Config.arrow_flight_fe_result_empty_location = false;
            Assertions.assertEquals(ImmutableList.of(THIS_FE),
                    onlyEndpoint(producer.getFlightInfoStatement(request, callOf("token"), descriptor)).getLocations());

            Config.arrow_flight_fe_result_empty_location = true;
            FlightEndpoint noLocation = onlyEndpoint(producer.getFlightInfoStatement(request, callOf("token"),
                    descriptor));
            Assertions.assertTrue(noLocation.getLocations().isEmpty(), "locations " + noLocation.getLocations());
            Assertions.assertEquals(1, FlightProtocolAdapter.of(ctx).getChannel().resultNum(),
                    "the SHOW result is cached, once");
        } finally {
            producer.close();
            FlightProtocolAdapter.of(ctx).getChannel().close();
        }
    }

    // The client takes a result that this FE holds with one DoGet: the rows are sent, then dropped here.
    @Test
    public void testDoGetSendsAResultHeldHereAndDropsIt() throws Exception {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("token"));
        FlightSqlChannel channel = FlightProtocolAdapter.of(ctx).getChannel();
        try (DorisFlightSqlProducer producer = new DorisFlightSqlProducer(THIS_FE, sessionsOf(ctx))) {
            channel.addOKResult("query-id", "use db1");
            VectorSchemaRoot held = channel.getResult("query-id").getVectorSchemaRoot();
            ServerStreamListener client = Mockito.mock(ServerStreamListener.class);

            producer.getStreamStatement(TicketStatementQuery.newBuilder()
                    .setStatementHandle(ByteString.copyFromUtf8("token:query-id")).build(), callOf("token"), client);

            InOrder sent = Mockito.inOrder(client);
            sent.verify(client).start(held);
            sent.verify(client).putNext();
            sent.verify(client).completed();
            sent.verifyNoMoreInteractions();
            Assertions.assertEquals(0, channel.resultNum());
        } finally {
            channel.close();
        }
    }

    // A query whose result stays on a backend keeps the backend's address in its endpoint whatever
    // the setting: only results this FE holds lose their location.
    @Test
    public void testBackendHeldResultKeepsTheBackendAddress() throws Exception {
        ConnectContext ctx = backendResultContext();
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(THIS_FE, sessionsOf(ctx));
        try (MockedConstruction<FlightSqlConnectProcessor> mocked = Mockito.mockConstruction(
                FlightSqlConnectProcessor.class, (mock, context) -> {
                    Mockito.doAnswer(invocation -> {
                        BackendResult.Part part = BackendResultTestSupport.part(new TUniqueId(1L, 2L),
                                "doris-be-0.doris-be.svc.cluster.local", 8050, 8060);
                        FlightProtocolAdapter.of(ctx).acceptBackendResult(ctx, BackendResultTestSupport.resultIn(
                                ImmutableList.of(part), ImmutableList.of()));
                        return null;
                    }).when(mock).handleQuery(Mockito.anyString());
                    Mockito.when(mock.getArrowSchema()).thenReturn(new Schema(new ArrayList<>()));
                })) {
            CommandStatementQuery request = CommandStatementQuery.newBuilder().setQuery("select 1").build();
            for (boolean emptyLocation : new boolean[] {true, false}) {
                Config.arrow_flight_fe_result_empty_location = emptyLocation;
                FlightEndpoint endpoint = onlyEndpoint(producer.getFlightInfoStatement(request, callOf("token"),
                        FlightDescriptor.command(new byte[0])));
                String handle = Any.parseFrom(endpoint.getTicket().getBytes()).unpack(TicketStatementQuery.class)
                        .getStatementHandle().toStringUtf8();
                // The version follows the address directly. No SQL travels in the result ticket.
                Assertions.assertEquals(9, handle.split("&", -1).length);
                Assertions.assertTrue(handle.startsWith("1-2&doris-be-0.doris-be.svc.cluster.local&8060&v1&42&T1&"));
                Assertions.assertEquals(
                        ImmutableList.of(Location.forGrpcInsecure("doris-be-0.doris-be.svc.cluster.local", 8050)),
                        endpoint.getLocations(), "arrow_flight_fe_result_empty_location=" + emptyLocation);
            }
        } finally {
            producer.close();
            FlightProtocolAdapter.of(ctx).getChannel().close();
        }
    }
}
