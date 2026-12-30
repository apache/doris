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

package org.apache.doris.arrowflight.sessions;

import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.protocol.BackendResult;
import org.apache.doris.qe.protocol.BackendResultTestSupport;
import org.apache.doris.qe.protocol.BackendResultTestSupport.Query;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * The idle reaper for deferred Arrow Flight queries (#67503). A sleeping Flight session whose last
 * query kept its coordinator alive (an external-table scan in batch mode, see #62259) gets that
 * query released by the connection timeout checker once
 * arrow_flight_deferred_query_idle_timeout_second, floored at the execution timeout the query ran
 * with, has passed since the query started -- released exactly once, whoever gets to it first (see
 * FlightProtocolAdapter). The session itself is not killed, wait_timeout still governs that, and a
 * MySQL session is untouched.
 */
public class FlightSqlDeferredQueryIdleTimeoutTest {
    private int savedIdleTimeout;
    private boolean savedRunningUnitTest;

    @BeforeEach
    public void setUp() {
        savedIdleTimeout = Config.arrow_flight_deferred_query_idle_timeout_second;
        savedRunningUnitTest = FeConstants.runningUnitTest;
        // ConnectContext.init() registers the session with Env unless running as a unit test.
        FeConstants.runningUnitTest = true;
    }

    @AfterEach
    public void tearDown() {
        Config.arrow_flight_deferred_query_idle_timeout_second = savedIdleTimeout;
        FeConstants.runningUnitTest = savedRunningUnitTest;
    }

    // A query of the session that started then and left a result the backends still need this frontend for.
    private static Query deferQuery(ConnectContext ctx, long startTimeMs, int execTimeoutS) {
        Query query = Mockito.mock(Query.class);
        FlightProtocolAdapter.of(ctx).acceptBackendResult(ctx,
                BackendResultTestSupport.deferredResultOf(query, startTimeMs, execTimeoutS));
        return query;
    }

    // A Flight session that ran a query and has been sleeping since; the client never closed it.
    private static ConnectContext sleepingFlightSession() {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("test-peer-identity"));
        ctx.setCommand(MysqlCommand.COM_SLEEP);
        ctx.setStartTime();
        return ctx;
    }

    @Test
    public void testIdleSessionReleasesDeferredQueryButIsNotKilled() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 7;
        ConnectContext ctx = sleepingFlightSession();
        long start = ctx.getStartTime();
        Query deferred = deferQuery(ctx, start, 5);

        // not idle for long enough yet
        ctx.checkTimeout(start + 7_000L);
        Mockito.verify(deferred, Mockito.never()).release();
        Assertions.assertFalse(ctx.isKilled());

        // past the bound: the deferred query is released and the session survives
        ctx.checkTimeout(start + 7_001L);
        Mockito.verify(deferred).release();
        Assertions.assertFalse(ctx.isKilled());

        // a later tick has nothing left to release
        ctx.checkTimeout(start + 60_000L);
        Mockito.verify(deferred, Mockito.times(1)).release();
        Assertions.assertFalse(ctx.isKilled());
    }

    // The bound counts from when the deferred query started, not from the session's last command:
    // a session option or a metadata request that came since neither finished the query nor is a
    // reason to keep its coordinator alive for another bound.
    @Test
    public void testBoundCountsFromTheQuerysStartNotTheSessionsLastCommand() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 7;
        ConnectContext ctx = sleepingFlightSession();
        // The query started 100s ago; the session's last command was just now.
        Query deferred = deferQuery(ctx, ctx.getStartTime() - 100_000L, 5);

        ctx.checkTimeout(ctx.getStartTime() + 1L);
        Mockito.verify(deferred).release();
        Assertions.assertFalse(ctx.isKilled());

        // The other way round as well: the bound of a query that just started is where it is,
        // however many commands the session runs in the meantime.
        long youngStart = ctx.getStartTime();
        Query young = deferQuery(ctx, youngStart, 5);
        ctx.refreshStartTime();
        ctx.checkTimeout(youngStart + 7_000L);
        Mockito.verify(young, Mockito.never()).release();
        ctx.checkTimeout(youngStart + 7_001L);
        Mockito.verify(young).release();
        Assertions.assertFalse(ctx.isKilled());
    }

    // The bound is floored at the execution timeout the query ran with -- a client may still be
    // pulling its results from the BE -- and that is the query's own (a SET_VAR hint), not the
    // session's.
    @Test
    public void testEachDeferredQueryIsBoundByItsOwnExecTimeout() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 3;
        for (int execTimeoutS : new int[] {5, 20}) {
            ConnectContext ctx = sleepingFlightSession();
            ctx.getSessionVariable().setQueryTimeoutS(900);
            long start = ctx.getStartTime();
            Query deferred = deferQuery(ctx, start, execTimeoutS);

            ctx.checkTimeout(start + execTimeoutS * 1000L);
            Mockito.verify(deferred, Mockito.never()).release();
            ctx.checkTimeout(start + execTimeoutS * 1000L + 1L);
            Mockito.verify(deferred).release();
            Assertions.assertFalse(ctx.isKilled());
        }
    }

    // The timeout checker does not run as a command of the session: the session's next request may
    // begin while the checker is releasing the previous one's query, and leave a query of its own.
    // The overdue query is released once, by whichever of the two got to it first, and the checker
    // does not touch the younger one, which it never decided about: the client may be pulling it.
    @Test
    public void testTheCheckerAndTheNextRequestReleaseAQueryExactlyOnce() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 7;
        ConnectContext ctx = sleepingFlightSession();
        FlightProtocolAdapter adapter = FlightProtocolAdapter.of(ctx);
        long now = ctx.getStartTime();

        // The next request comes in the middle of the checker's release.
        Query overdue = deferQuery(ctx, now - 100_000L, 5);
        Query[] next = new Query[1];
        Mockito.doAnswer(invocation -> {
            adapter.beginRequest();
            next[0] = deferQuery(ctx, now, 20);
            return null;
        }).when(overdue).release();
        ctx.checkTimeout(now + 1L);
        Mockito.verify(overdue, Mockito.times(1)).release();
        Mockito.verify(next[0], Mockito.never()).release();
        // Later ticks find the young one within its bound, the old one gone.
        ctx.checkTimeout(now + 20_000L);
        Mockito.verify(next[0], Mockito.never()).release();
        ctx.checkTimeout(now + 20_001L);
        Mockito.verify(next[0]).release();
        Mockito.verify(overdue, Mockito.times(1)).release();

        // The other way round: the checker comes in the middle of the next request's release, and
        // once more after it.
        Query overdueToo = deferQuery(ctx, now - 100_000L, 5);
        Mockito.doAnswer(invocation -> {
            ctx.checkTimeout(now + 1L);
            return null;
        }).when(overdueToo).release();
        adapter.beginRequest();
        ctx.checkTimeout(now + 1L);
        Mockito.verify(overdueToo, Mockito.times(1)).release();
        Assertions.assertFalse(ctx.isKilled());
    }

    // One query failing to be released does not keep the queries of other sessions from it: the
    // checker goes through all of them on one thread. Nor is the failed release tried again.
    @Test
    public void testAFailingReleaseDoesNotStopTheChecker() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 7;
        ConnectContext ctx = sleepingFlightSession();
        long now = ctx.getStartTime();
        Query failing = deferQuery(ctx, now - 100_000L, 5);
        Mockito.doThrow(new RuntimeException("boom")).when(failing).release();

        Assertions.assertDoesNotThrow(() -> ctx.checkTimeout(now + 1L));
        ctx.checkTimeout(now + 2L);

        Mockito.verify(failing, Mockito.times(1)).release();
        Assertions.assertFalse(ctx.isKilled());
    }

    // A query the backends do not need this frontend for is released by the request that ran it. That
    // request may still be at it, on another thread, when the session already counts as sleeping.
    @Test
    public void testAQueryItsRequestReleasesIsNotTheReapers() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 7;
        ConnectContext ctx = sleepingFlightSession();
        Query query = Mockito.mock(Query.class);
        BackendResult result = BackendResultTestSupport.resultOf(query, new TUniqueId(1, 1), new TUniqueId(1, 2),
                false);
        FlightProtocolAdapter.of(ctx).acceptBackendResult(ctx, result);

        ctx.checkTimeout(ctx.getStartTime() + 3_600_000L);

        Mockito.verify(query, Mockito.never()).release();
        Assertions.assertTrue(result.isOpen());
    }

    @Test
    public void testZeroDisablesTheReaper() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 0;
        ConnectContext ctx = sleepingFlightSession();
        Query deferred = deferQuery(ctx, ctx.getStartTime(), 5);

        // idle for almost the whole wait_timeout: nothing is released and the session is alive
        long waitTimeoutMs = ctx.getSessionVariable().getWaitTimeoutS() * 1000L;
        ctx.checkTimeout(ctx.getStartTime() + waitTimeoutMs - 1);
        Mockito.verify(deferred, Mockito.never()).release();
        Assertions.assertFalse(ctx.isKilled());
    }

    @Test
    public void testNothingDeferredMeansNothingToReap() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 7;
        ConnectContext ctx = sleepingFlightSession();
        Assertions.assertNull(FlightProtocolAdapter.of(ctx).getRequestResult());

        ctx.checkTimeout(ctx.getStartTime() + 3_600_000L);
        Assertions.assertFalse(ctx.isKilled());
    }

    @Test
    public void testMysqlSessionIsUntouched() {
        Config.arrow_flight_deferred_query_idle_timeout_second = 1;
        ConnectContext ctx = new ConnectContext();
        ctx.setCommand(MysqlCommand.COM_SLEEP);
        ctx.setStartTime();

        // idle far beyond the Flight bound but within wait_timeout: still alive
        ctx.checkTimeout(ctx.getStartTime() + 3_600_000L);
        Assertions.assertFalse(ctx.isKilled());
    }
}
