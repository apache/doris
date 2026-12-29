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

import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter;
import org.apache.doris.arrowflight.results.FlightSqlEndpointsLocation;
import org.apache.doris.arrowflight.sessions.FlightSessionsManager;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TokenManager;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.protocol.ProtocolGolden;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TUniqueId;

import com.google.protobuf.Any;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightProducer.CallContext;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.TicketStatementQuery;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;

/**
 * Compares the tickets that a frontend hands out for results that stay on a backend with a golden
 * file.
 *
 * <p>The client passes the ticket on to a backend, where {@code decode_ticket} in
 * {@code be/src/service/arrow_flight/flight_sql_service.cpp} checks its signature and takes it apart.
 * So its text is a format between FE and BE, and during an upgrade the two can be of different
 * versions.
 *
 * <p>The golden file holds each ticket next to what it was made from, including the token that signs
 * it, which lets a test of the backend read the same file. Regenerate it as {@link ProtocolGolden}
 * describes.
 */
public class FlightTicketFormatTest {
    private static final String GOLDEN_FILE = "flight-tickets.txt";
    private static final TNetworkAddress FLIGHT_SERVER = new TNetworkAddress("flight.example.com", 8050);
    private static final int CLUSTER_ID = 42;
    private static final TokenManager.TokenEntry TOKEN = new TokenManager.TokenEntry("T1", "flight-test-token");
    // When the tickets of the golden file were issued, and for how long.
    private static final long ISSUED_MS = 1700000000000L;
    private static final int LIFETIME_SECONDS = 300;

    private boolean prevRunningUnitTest;

    @BeforeEach
    public void setUp() {
        // Lets ConnectContext.init() do without a running FE.
        prevRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
    }

    @AfterEach
    public void tearDown() {
        FeConstants.runningUnitTest = prevRunningUnitTest;
    }

    @Test
    public void testTicketOfResultOnBackend() throws Exception {
        String actual = "cluster: " + CLUSTER_ID
                + "\ntoken id: " + TOKEN.getTokenId()
                + "\ntoken: " + TOKEN.getToken()
                + "\nissued: " + ISSUED_MS
                + "\nexpires: " + (ISSUED_MS + LIFETIME_SECONDS * 1000L) + "\n"
                + render(resultOn("10.1.2.3", 0x1a2b, 3))
                // Either half of an id can be negative.
                + render(resultOn("doris-be-0.doris-be.svc.cluster.local", -1, Long.MIN_VALUE))
                + render(resultOn("2001:db8::1", 1, 2))
                // enable_parallel_result_sink leaves a part of the result on each backend.
                + render(resultOn("10.1.2.3", 1, 2), resultOn("10.1.2.4", 1, 3));
        ProtocolGolden.verify(GOLDEN_FILE, actual);
    }

    private static FlightSqlEndpointsLocation resultOn(String host, long idHi, long idLo) {
        return new FlightSqlEndpointsLocation(new TUniqueId(idHi, idLo), FLIGHT_SERVER,
                new TNetworkAddress(host, 8060), new ArrayList<>());
    }

    private static String render(FlightSqlEndpointsLocation... results) throws Exception {
        List<String> tickets = ticketsFor(results);
        Assertions.assertEquals(results.length, tickets.size());
        // The producer signs all tickets of a request with the time of the request. The golden file needs a
        // fixed time, so it holds what the same signer makes of the same results then.
        FlightTicketSigner ofTheRequest = signer(Long.parseLong(tickets.get(0).split("&")[6]),
                Config.arrow_flight_ticket_lifetime_seconds);
        FlightTicketSigner ofTheGolden = signer(ISSUED_MS, LIFETIME_SECONDS);
        StringBuilder text = new StringBuilder("\n");
        for (int i = 0; i < results.length; i++) {
            TUniqueId id = results[i].getFinstId();
            TNetworkAddress address = results[i].getResultInternalServiceAddr();
            String ticket = tickets.get(i);
            String unsigned = ticket.substring(0, ticket.indexOf("&v1&"));
            Assertions.assertEquals(ofTheRequest.sign(unsigned), ticket);
            text.append("id: ").append(id.hi).append(' ').append(id.lo)
                    .append("\nhost: ").append(address.hostname)
                    .append("\nport: ").append(address.port)
                    .append("\nticket: ").append(ofTheGolden.sign(unsigned)).append('\n');
        }
        return text.toString();
    }

    private static TokenManager.Snapshot tokens() {
        return new TokenManager.Snapshot(List.of(TOKEN), TOKEN.getTokenId());
    }

    private static FlightTicketSigner signer(long issuedMs, int lifetimeSeconds) throws Exception {
        return new FlightTicketSigner(tokens(), CLUSTER_ID, issuedMs, lifetimeSeconds);
    }

    // The tickets that GetFlightInfo answers with for a query whose execution leaves these results on backends.
    private static List<String> ticketsFor(FlightSqlEndpointsLocation... results) throws Exception {
        String query = "select k from t";
        ConnectContext ctx = ConnectContext.forFlight("token");
        Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(env.getClusterId()).thenReturn(CLUSTER_ID);
        Mockito.when(env.getTokenManager().getSnapshot()).thenReturn(tokens());
        ctx.setEnv(env);
        FlightSessionsManager sessions = Mockito.mock(FlightSessionsManager.class);
        Mockito.when(sessions.getConnectContext("token")).thenReturn(ctx);
        CallContext call = Mockito.mock(CallContext.class);
        Mockito.when(call.peerIdentity()).thenReturn("token");
        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure("127.0.0.1", 9090), sessions);
        try (MockedConstruction<FlightSqlConnectProcessor> ignored = Mockito.mockConstruction(
                FlightSqlConnectProcessor.class, (processor, context) -> {
                    Mockito.doAnswer(invocation -> {
                        FlightProtocolAdapter.of(ctx).beforeQuery(ctx);
                        for (FlightSqlEndpointsLocation result : results) {
                            ctx.addFlightSqlEndpointsLocation(result);
                        }
                        return null;
                    }).when(processor).handleQuery(query);
                    Mockito.when(processor.getArrowSchema()).thenReturn(new Schema(new ArrayList<>()));
                })) {
            List<String> tickets = new ArrayList<>();
            for (FlightEndpoint endpoint : producer.getFlightInfoStatement(
                    CommandStatementQuery.newBuilder().setQuery(query).build(), call,
                    FlightDescriptor.command(new byte[0])).getEndpoints()) {
                tickets.add(Any.parseFrom(endpoint.getTicket().getBytes()).unpack(TicketStatementQuery.class)
                        .getStatementHandle().toStringUtf8());
            }
            return tickets;
        } finally {
            producer.close();
            ctx.getFlightSqlChannel().close();
        }
    }
}
