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
import org.apache.doris.arrowflight.sessions.FlightSessionsManager;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.TokenManager;
import org.apache.doris.common.profile.ProfileManager;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.proto.InternalService.PFetchArrowFlightSchemaResult;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.MockedBackendFactory.DefaultPBackendServiceImpl;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.Futures;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightProducer.CallContext;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.TicketStatementQuery;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.verification.VerificationMode;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * What a query whose rows stay on the backends holds on this frontend, and when it lets go of it, seen from the
 * outside: GetFlightInfo runs real statements through the planner and a real coordinator on a mocked backend, and
 * only the backend's answer to the schema request is made up.
 */
public class FlightQueryReleaseTest extends TestWithFeService {
    private static final String QUERY = "select number from numbers('number' = '1')";

    private FrontendServiceImpl frontendService;

    @Override
    protected void runBeforeAll() throws Exception {
        frontendService = new FrontendServiceImpl(ExecuteEnv.getInstance());
    }

    // The backend buffers the rows on its own, so once the tickets are out this frontend keeps nothing of the query
    // but the way to stop it, for a backend that sees the client close its stream early.
    @Test
    public void testAQueryIsReleasedOnceItsTicketsAreOut() throws Exception {
        try (Session session = new Session(false)) {
            FlightInfo info = session.getFlightInfo(QUERY);

            Coordinator query = Iterables.getOnlyElement(session.attempts);
            assertReleased(query);
            Assertions.assertEquals("OK", taskState(query));
            session.assertCancelled(query, Mockito.never());
            Assertions.assertEquals(TStatusCode.OK, closeStreamEarly(onlyResultId(info)));
            session.assertCancelled(query, Mockito.times(1));
        }
    }

    // The backends of a scan in batch mode come back to this frontend for splits while the client pulls the rows, and
    // this frontend is not told when they are done. The next request of the session stands in for that moment.
    @Test
    public void testAQueryTheBackendsStillNeedThisFrontendForEndsWithTheNextRequest() throws Exception {
        try (Session session = new Session(true)) {
            session.getFlightInfo(QUERY);
            Coordinator first = Iterables.getOnlyElement(session.attempts);
            assertHeld(first);

            FlightInfo info = session.getFlightInfo(QUERY);

            assertReleased(first);
            Assertions.assertEquals("OK", taskState(first));
            Coordinator second = session.attempts.get(1);
            assertHeld(second);
            session.assertCancelled(first, Mockito.never());
            session.assertCancelled(second, Mockito.never());
            Assertions.assertEquals(TStatusCode.OK, closeStreamEarly(onlyResultId(info)));
            session.assertCancelled(second, Mockito.times(1));
        }
    }

    // A client that sends no further request must not hold the query for good: a bound of its own ends it, and so does
    // the end of the session. Whichever comes first, the query is released once.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAQueryTheBackendsStillNeedThisFrontendForEndsWithoutANextRequest(boolean idle) throws Exception {
        try (Session session = new Session(true)) {
            session.getFlightInfo(QUERY);
            Coordinator query = Iterables.getOnlyElement(session.attempts);
            assertHeld(query);

            if (idle) {
                session.ctx.checkTimeout(System.currentTimeMillis());
                assertHeld(query);
                // Past the bound (an hour by default), not past wait_timeout (eight hours).
                session.ctx.checkTimeout(System.currentTimeMillis() + 2 * 3600 * 1000L);
                assertReleased(query);
                session.ctx.checkTimeout(System.currentTimeMillis() + 3 * 3600 * 1000L);
            }
            session.ctx.releaseProtocolSession();
            session.ctx.releaseProtocolSession();

            assertReleased(query);
            Assertions.assertEquals("OK", taskState(query));
            session.assertCancelled(query, Mockito.never());
        }
    }

    // Closing a session does not wait for the command it is running. A query that command dispatches afterwards has
    // no next request and no idle check to end it, so the command releases it itself; its client still gets the rows.
    @Test
    public void testAQueryOfASessionClosedMeanwhileIsReleasedAtOnce() throws Exception {
        try (Session session = new Session(true)) {
            session.afterDispatch = session.ctx::releaseProtocolSession;

            FlightInfo info = session.getFlightInfo(QUERY);

            Coordinator query = Iterables.getOnlyElement(session.attempts);
            Assertions.assertEquals(query.getQueryId(), onlyResultId(info));
            assertReleased(query);
            session.assertCancelled(query, Mockito.never());
        }
    }

    // The statement is replanned and run again when its dispatch fails with an error a new plan can avoid. By then the
    // coordinator has settled where the rows of the failed attempt would be, and nothing will be pulled from there.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testOnlyTheAttemptThatRanIsDelivered(boolean needsFrontend) throws Exception {
        try (Session session = new Session(needsFrontend)) {
            DefaultPBackendServiceImpl.failNextExecPlanFragments(1,
                    SystemInfoService.ERROR_E230 + " injected replan error");

            FlightInfo info = session.getFlightInfo(QUERY);

            Assertions.assertEquals(0, DefaultPBackendServiceImpl.getPendingExecPlanFragmentFailures());
            Assertions.assertEquals(2, session.attempts.size());
            Coordinator failed = session.attempts.get(0);
            Coordinator ran = session.attempts.get(1);
            Assertions.assertNotEquals(failed.getQueryId(), ran.getQueryId());
            Assertions.assertEquals(ran.getQueryId(), onlyResultId(info));
            assertReleased(failed);
            if (needsFrontend) {
                assertHeld(ran);
            } else {
                assertReleased(ran);
            }
            Assertions.assertEquals(TStatusCode.NOT_FOUND, closeStreamEarly(failed.getQueryId()));
            session.assertCancelled(ran, Mockito.never());
            Assertions.assertEquals(TStatusCode.OK, closeStreamEarly(ran.getQueryId()));
            session.assertCancelled(ran, Mockito.times(1));
        } finally {
            DefaultPBackendServiceImpl.failNextExecPlanFragments(0);
        }
    }

    // The query runs, but the request fails before it answers with tickets. No client will ever pull the rows, so the
    // query is stopped on the backends, which would otherwise work on until their result buffer times out.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAQueryWhoseRequestFailsIsStoppedAndReleased(boolean needsFrontend) throws Exception {
        try (Session session = new Session(needsFrontend)) {
            session.failSchemaRequests();

            FlightRuntimeException failure = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> session.getFlightInfo(QUERY));

            Assertions.assertTrue(failure.getMessage().contains("injected schema failure"), failure.getMessage());
            Coordinator query = Iterables.getOnlyElement(session.attempts);
            TUniqueId queryId = query.getQueryId();
            session.assertCancelled(query, Mockito.times(1));
            assertReleased(query);
            if (needsFrontend) {
                InOrder order = Mockito.inOrder(session.backends, query);
                order.verify(session.backends).cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.eq(queryId),
                        Mockito.any());
                order.verify(query).close();
            }
            // No ticket names the result, so no backend can report the end of a stream of it.
            Assertions.assertEquals(TStatusCode.NOT_FOUND, closeStreamEarly(queryId));
        }
    }

    // One FlightInfo describes one result. A query that is not the last statement of its request has run by the time
    // it is refused, and is stopped and released like that of any other request that fails.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAQueryThatIsNotTheLastStatementIsStoppedAndReleased(boolean needsFrontend) throws Exception {
        try (Session session = new Session(needsFrontend)) {
            FlightRuntimeException refusal = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> session.getFlightInfo(QUERY + "; set @release_test = 1"));

            Assertions.assertTrue(refusal.getMessage().contains("Only be one stmt that returns the result"),
                    refusal.getMessage());
            Coordinator query = Iterables.getOnlyElement(session.attempts);
            session.assertCancelled(query, Mockito.times(1));
            assertReleased(query);
            Assertions.assertEquals(TStatusCode.NOT_FOUND, closeStreamEarly(query.getQueryId()));
        }
    }

    // Until a follower has replayed the tokens of the master, it cannot sign a ticket. A query whose rows nobody could
    // pull is refused before anything of it runs, because an OUTFILE deletes files before it writes its own.
    @Test
    public void testAQueryWhoseTicketsCannotBeSignedDoesNotRun() throws Exception {
        try (Session session = new Session(false)) {
            Env withoutTokens = Mockito.spy(Env.getCurrentEnv());
            Mockito.doReturn(new TokenManager()).when(withoutTokens).getTokenManager();
            session.ctx.setEnv(withoutTokens);

            FlightRuntimeException refusal = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> session.getFlightInfo(QUERY));

            Assertions.assertTrue(refusal.getMessage().contains("Flight signing token is not ready"),
                    refusal.getMessage());
            Assertions.assertTrue(session.attempts.isEmpty());
        }
    }

    // Closed once: the queue slot is given back and the scan nodes are stopped. And no longer registered.
    private static void assertReleased(Coordinator query) {
        Mockito.verify(query, Mockito.times(1)).close();
        Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(query.getQueryId()));
    }

    private static void assertHeld(Coordinator query) {
        Mockito.verify(query, Mockito.never()).close();
        Assertions.assertSame(query, QeProcessorImpl.INSTANCE.getCoordinator(query.getQueryId()));
        Assertions.assertEquals("RUNNING", taskState(query));
    }

    private static String taskState(Coordinator query) {
        return ProfileManager.getInstance().findProfileElementObject(DebugUtil.printId(query.getQueryId()))
                .infoStrings.get(SummaryProfile.TASK_STATE);
    }

    private static TUniqueId onlyResultId(FlightInfo info) throws Exception {
        byte[] bytes = Iterables.getOnlyElement(info.getEndpoints()).getTicket().getBytes();
        TicketStatementQuery ticket = Any.parseFrom(bytes).unpack(TicketStatementQuery.class);
        return DebugUtil.parseTUniqueIdFromString(ticket.getStatementHandle().toStringUtf8().split("&")[0]);
    }

    // What a backend calls when it sees the client close a result stream before its end.
    private TStatusCode closeStreamEarly(TUniqueId resultId) throws Exception {
        return frontendService.cancelFlightQuery(resultId).getStatusCode();
    }

    /** An Arrow Flight SQL session whose coordinators and backend rpcs the test can look at. */
    private final class Session implements AutoCloseable {
        final ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("flight-query-release-peer"));
        // The coordinator of every attempt to run a query, in the order they were built.
        final List<Coordinator> attempts = new ArrayList<>();
        final BackendServiceProxy backends = Mockito.spy(BackendServiceProxy.getInstance());
        // Runs between the dispatch of a query and what this frontend does with its result.
        Runnable afterDispatch = () -> { };

        private final DorisFlightSqlProducer producer;
        private final MockedStatic<EnvFactory> factories;
        private final MockedStatic<BackendServiceProxy> proxies;

        // needsFrontend stands in for a scan the backends keep coming back to this frontend for.
        Session(boolean needsFrontend) throws Exception {
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            ctx.setRemoteIP("127.0.0.1");
            ctx.setEnv(Env.getCurrentEnv());
            // The instances of a backend share one result, which goes by the id of the query.
            ctx.getSessionVariable().setEnableParallelResultSink(true);
            ctx.getSessionVariable().enableProfile = true;

            ByteArrayOutputStream schema = new ByteArrayOutputStream();
            MessageSerializer.serialize(new WriteChannel(Channels.newChannel(schema)),
                    new Schema(Collections.singletonList(Field.nullable("number", new ArrowType.Int(64, true)))));
            Mockito.doReturn(Futures.immediateFuture(PFetchArrowFlightSchemaResult.newBuilder()
                    .setStatus(PStatus.newBuilder().setStatusCode(0))
                    .setSchema(ByteString.copyFrom(schema.toByteArray())).build()))
                    .when(backends).fetchArrowFlightSchema(Mockito.any(), Mockito.any());

            FlightSessionsManager sessions = Mockito.mock(FlightSessionsManager.class);
            Mockito.when(sessions.getConnectContext(Mockito.anyString())).thenReturn(ctx);
            producer = new DorisFlightSqlProducer(Location.forGrpcInsecure("127.0.0.1", 9090), sessions);

            EnvFactory factory = Mockito.mock(EnvFactory.class, Mockito.withSettings()
                    .spiedInstance(EnvFactory.getInstance())
                    .defaultAnswer(invocation -> {
                        Object created = invocation.callRealMethod();
                        return created instanceof Coordinator ? watch((Coordinator) created, needsFrontend) : created;
                    }));
            factories = Mockito.mockStatic(EnvFactory.class);
            factories.when(EnvFactory::getInstance).thenReturn(factory);
            proxies = Mockito.mockStatic(BackendServiceProxy.class, Mockito.CALLS_REAL_METHODS);
            proxies.when(BackendServiceProxy::getInstance).thenReturn(backends);
        }

        private Coordinator watch(Coordinator built, boolean needsFrontend) throws Exception {
            Coordinator watched = Mockito.spy(built);
            Mockito.doReturn(needsFrontend).when(watched).mustOutliveDispatch();
            Mockito.doAnswer(invocation -> {
                invocation.callRealMethod();
                afterDispatch.run();
                return null;
            }).when(watched).exec();
            attempts.add(watched);
            return watched;
        }

        void failSchemaRequests() throws Exception {
            Mockito.doThrow(new RpcException("127.0.0.1", "injected schema failure"))
                    .when(backends).fetchArrowFlightSchema(Mockito.any(), Mockito.any());
        }

        FlightInfo getFlightInfo(String sql) {
            CallContext call = Mockito.mock(CallContext.class);
            Mockito.when(call.peerIdentity()).thenReturn("flight-query-release-peer");
            try {
                return producer.getFlightInfoStatement(CommandStatementQuery.newBuilder().setQuery(sql).build(), call,
                        FlightDescriptor.command(new byte[0]));
            } finally {
                connectContext.setThreadLocalInfo();
            }
        }

        // How often the only backend was told to stop the query.
        void assertCancelled(Coordinator query, VerificationMode times) throws Exception {
            TUniqueId queryId = query.getQueryId();
            Mockito.verify(backends, times).cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.eq(queryId),
                    Mockito.any());
        }

        @Override
        public void close() throws Exception {
            try {
                ctx.releaseProtocolSession();
                producer.close();
            } finally {
                proxies.close();
                factories.close();
                connectContext.setThreadLocalInfo();
            }
        }
    }
}
