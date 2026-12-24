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

package org.apache.doris.datasource.doris.source;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.doris.RemoteDorisExternalCatalog;
import org.apache.doris.datasource.doris.RemoteDorisExternalTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;

import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.auth2.BasicCallHeaderAuthenticator;
import org.apache.arrow.flight.auth2.GeneratedBearerTokenAuthenticator;
import org.apache.arrow.flight.grpc.CredentialCallOption;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.NoOpFlightSqlProducer;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.mockito.Mockito;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Isolated
public class RemoteDorisScanNodeTest {
    private static final String USER = "catalog_user";
    private static final String PASSWORD = "catalog_password";

    private static class RecordingRemoteFrontend extends NoOpFlightSqlProducer {
        final List<String> queries = new CopyOnWriteArrayList<>();

        @Override
        public FlightInfo getFlightInfoStatement(CommandStatementQuery command, CallContext context,
                FlightDescriptor descriptor) {
            String query = command.getQuery();
            queries.add(query);
            FlightEndpoint endpoint = new FlightEndpoint(new Ticket(query.getBytes(StandardCharsets.UTF_8)),
                    Location.forGrpcInsecure("127.0.0.1", 9999));
            return new FlightInfo(new Schema(Collections.emptyList()), descriptor,
                    Collections.singletonList(endpoint), -1, -1);
        }
    }

    private BufferAllocator serverAllocator;
    private RecordingRemoteFrontend remote;
    private FlightServer server;
    private Pair<String, Integer> hostAndPort;
    private StatementContext statementContext;

    @BeforeEach
    public void startRemoteFrontend() throws Exception {
        ConnectContext ctx = new ConnectContext();
        statementContext = new StatementContext(ctx, new OriginStatement("select 1", 0));
        ctx.setStatementContext(statementContext);
        ctx.setThreadLocalInfo();
        serverAllocator = new RootAllocator();
        remote = new RecordingRemoteFrontend();
        // The handshake the scan performs (authenticateBasicToken) opens a session and issues a bearer
        // token for it, and the peer identity a later call carries is the one authenticated then.
        server = FlightServer.builder(serverAllocator, Location.forGrpcInsecure("127.0.0.1", 0), remote)
                .headerAuthenticator(new GeneratedBearerTokenAuthenticator(
                        new BasicCallHeaderAuthenticator((user, password) -> {
                            if (USER.equals(user) && PASSWORD.equals(password)) {
                                return () -> user;
                            }
                            throw CallStatus.UNAUTHENTICATED.withDescription("bad credentials").toRuntimeException();
                        })))
                .build()
                .start();
        hostAndPort = Pair.of("127.0.0.1", server.getPort());
    }

    @AfterEach
    public void stopRemoteFrontend() throws Exception {
        statementContext.close();
        ConnectContext.remove();
        server.close();
        serverAllocator.close();
    }

    private RemoteDorisScanNode planningScanNode(boolean explainOnly) {
        RemoteDorisExternalCatalog catalog = Mockito.mock(RemoteDorisExternalCatalog.class);
        Mockito.when(catalog.getFeArrowNodes()).thenReturn(
                Collections.singletonList(hostAndPort.first + ":" + hostAndPort.second));
        Mockito.when(catalog.getUsername()).thenReturn(USER);
        Mockito.when(catalog.getPassword()).thenReturn(PASSWORD);
        Mockito.when(catalog.getQueryRetryCount()).thenReturn(1);
        Mockito.when(catalog.getQueryTimeoutSec()).thenReturn(10);
        RemoteDorisExternalTable table = Mockito.mock(RemoteDorisExternalTable.class);
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getExternalTableName()).thenReturn("test_db.test_table");
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        tuple.setTable(table);
        RemoteDorisScanNode node = new RemoteDorisScanNode(new PlanNodeId(0), tuple, false,
                ConnectContext.get().getSessionVariable(), ScanContext.builder().explainOnly(explainOnly).build());
        Deencapsulation.setField(node, "source", new RemoteDorisSource(tuple));
        return node;
    }

    @Test
    public void testFlightHostnameCanMatchAResolverScheme() throws Exception {
        // Resolve the alias locally without depending on the machine's hosts file.
        Location location = Mockito.spy(Location.forGrpcInsecure("dns", server.getPort()));
        InetAddress alias = InetAddress.getByAddress("dns", new byte[] {127, 0, 0, 1});
        Mockito.doReturn(new InetSocketAddress(alias, server.getPort())).when(location).toSocketAddress();
        try (BufferAllocator allocator = new RootAllocator();
                FlightClient client = RemoteDorisScanNode.newClient(allocator, location);
                FlightSqlClient sqlClient = new FlightSqlClient(client)) {
            CredentialCallOption token = client.authenticateBasicToken(USER, PASSWORD).orElseThrow(AssertionError::new);
            sqlClient.execute("select 1", token);
        }
        Assertions.assertEquals(Collections.singletonList("select 1"), remote.queries);
    }

    @Test
    public void testFlightSessionConnectsDirectly() throws Exception {
        ProxySelector original = ProxySelector.getDefault();
        ProxySelector selector = Mockito.mock(ProxySelector.class);
        Mockito.when(selector.select(Mockito.any(URI.class))).thenReturn(Collections.singletonList(Proxy.NO_PROXY));
        try {
            ProxySelector.setDefault(selector);
            RemoteDorisScanNode node = planningScanNode(false);
            Assertions.assertEquals(1, node.getSplits(1).size());
            node.stop();
            Assertions.assertEquals(1, remote.queries.size());
            Mockito.verify(selector, Mockito.never())
                    .select(Mockito.argThat(uri -> uri.getPort() == hostAndPort.second));
        } finally {
            ProxySelector.setDefault(original);
        }
    }

    @Test
    public void testExecutionWithoutOriginStatement() throws Exception {
        statementContext.setOriginStatement(null);
        RemoteDorisScanNode node = planningScanNode(false);
        Assertions.assertEquals(1, node.getSplits(1).size());
        Assertions.assertEquals(1, remote.queries.size());
        node.stop();
    }

    @Test
    public void testExplainDoesNotExecuteRemoteQuery() throws Exception {
        // The statement text is not authoritative, even if it is missing or has leading comments.
        statementContext.setOriginStatement(new OriginStatement("/* comment */ explain select 1", 0));
        RemoteDorisScanNode node = planningScanNode(true);
        Assertions.assertTrue(node.getSplits(1).isEmpty());
        Assertions.assertTrue(remote.queries.isEmpty());
        statementContext.setOriginStatement(null);
        Assertions.assertTrue(node.getSplits(1).isEmpty());
        Assertions.assertTrue(remote.queries.isEmpty());
    }
}
