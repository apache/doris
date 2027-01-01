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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlClientProtocol;
import org.apache.doris.mysql.protocol.MysqlConnectProcessor;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.protocol.ClientProtocols;
import org.apache.doris.qe.protocol.MysqlPacketText;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.qe.protocol.RecordingMysqlChannel.RecordedPacket;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.utframe.MockedBackendFactory.DefaultPBackendServiceImpl;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Requests to a frontend that is not the master. It forwards the statements that it may not run itself, one by one, and
 * passes on the packets that the master answers with. The client must not notice, so it has to get the packets that the
 * master sends to a client of its own. What those are is recorded by
 * {@link org.apache.doris.qe.protocol.MysqlPacketGoldenTest}.
 *
 * <p>The frontend of this test plays both parts. The RPC to the master is replaced by a call of the method that
 * serves it there. The backend is a mocked one, which returns the rows that a test gives it.
 */
public class MysqlForwardingTest extends TestWithFeService {
    private static final String DB_NAME = "mysql_forwarding_db";
    private static final int MULTI_STATEMENTS = MysqlCapability.Flag.CLIENT_MULTI_STATEMENTS.getFlagBit();
    private static final int DEPRECATE_EOF = MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();
    private static final HexFormat HEX = HexFormat.ofDelimiter(" ");
    // The rows 7 and NULL of an INT column, as a backend encodes them for a query and for a prepared statement.
    private static final byte[][] TEXT_ROWS = {{1, '7'}, {(byte) 0xFB}};
    private static final byte[][] BINARY_ROWS = {{0, 0, 7, 0, 0, 0}, {0, 4}};
    private static final String THE_NEXT_REQUEST = "select 'the next request'";
    private static final String QUERY_WITH_PARAMETER = "select k from t where k > ?";
    // The NULL bitmap, whether the types follow, the type INT and the value 5.
    private static final String INT_PARAMETER = "00 01 03 00 05 00 00 00";
    // A query cannot be prepared on a session that forwards all of them, but its executions can be forwarded.
    private static final byte[] FORWARD_QUERIES = query("set force_forward_all_queries = true");

    /** The release of the master. An older one knows less of what the frontends tell each other about the client. */
    private enum MasterRelease {
        CURRENT,
        // Does not know that the cursor of an empty result can stay open.
        V4_1,
        // Knows neither about cursors nor about capabilities, except CLIENT_DEPRECATE_EOF, and does not confirm that
        // its packets follow that one.
        V4_0,
        // Does not know CLIENT_DEPRECATE_EOF either.
        V3_1
    }

    private int forwardedStatements;

    @Override
    protected void runBeforeAll() throws Exception {
        // As DorisFE does. The frontend of the tests otherwise serves no protocol.
        ExecuteEnv.getInstance().setClientProtocols(
                new ClientProtocols(List.of(), MysqlClientProtocol::newForwardReplay));
        createDatabaseAndUse(DB_NAME);
        createTable("create table t (k int) duplicate key(k) distributed by hash(k) buckets 1"
                + " properties('replication_num' = '1')");
    }

    @Test
    public void testAStatementInTheMiddleFailsOnTheMaster() throws Exception {
        assertSameAsOnTheMaster(2, false,
                "drop database if exists nope; drop database nope; drop database if exists nope");
        // The first statement runs on the frontend that the client is connected to.
        assertSameAsOnTheMaster(1, false, "select 1; drop database nope; select 2");
        assertSameAsOnTheMaster(1, false, "show proc '/nope'; select 1");
        assertSameAsOnTheMaster(1, true, "select no_such_function(1); select 1");
        assertSameAsOnTheMaster(2, true, "select 1; select no_such_function(1); select 2");
    }

    @Test
    public void testAQueryInTheMiddleSucceedsOnTheMaster() throws Exception {
        assertSameAsOnTheMaster(2, true, "select 1; select 2");
        assertSameAsOnTheMaster(2, true, "select k from t where false; select 1");
        assertSameAsOnTheMaster(3, true, "select 1; drop database if exists nope; select 2");
        // SET runs on the frontend that the client is connected to.
        assertSameAsOnTheMaster(2, true, "select 1; set @a = 3; select @a");
    }

    @Test
    public void testAnotherStatementInTheMiddleSucceedsOnTheMaster() throws Exception {
        assertSameAsOnTheMaster(2, false, "drop database if exists nope; select 1; drop database if exists nope");
    }

    // An older master leaves more to the frontend that the client is connected to.
    @Test
    public void testASingleStatement() throws Exception {
        for (MasterRelease master : MasterRelease.values()) {
            for (int flags : new int[] {DEPRECATE_EOF, 0}) {
                assertSameAsOnTheMaster(1, master, new Client(flags, true, TEXT_ROWS, query("select k from t")));
                assertSameAsOnTheMaster(1, master, new Client(flags, true, null, query("select k from t")));
                assertSameAsOnTheMaster(1, master, new Client(flags, true, null, query("select k from nope")));
                assertSameAsOnTheMaster(1, master, new Client(flags, false, null, query("drop database nope")));
                assertSameAsOnTheMaster(1, master, new Client(flags, false, null, query("show proc '/'")));
            }
        }
    }

    @Test
    public void testExecutionsOfAPreparedCommand() throws Exception {
        // The OK packet of a 3.1 master is one byte shorter, because it does not know the client's capabilities.
        for (MasterRelease master : new MasterRelease[] {
                MasterRelease.CURRENT, MasterRelease.V4_1, MasterRelease.V4_0}) {
            for (String sql : new String[] {
                    "drop database if exists nope", "drop database nope", "show proc '/'"}) {
                for (int flags : new int[] {DEPRECATE_EOF, 0}) {
                    assertSameAsOnTheMaster(2, master, new Client(flags, false, null,
                            prepare(sql), execute(0, ""), execute(0, ""), query(THE_NEXT_REQUEST)));
                }
            }
        }
    }

    @Test
    public void testExecutionsOfAPreparedQuery() throws Exception {
        for (MasterRelease master : MasterRelease.values()) {
            for (int flags : new int[] {DEPRECATE_EOF, 0}) {
                for (byte[][] rows : new byte[][][] {BINARY_ROWS, null}) {
                    // The second execution leaves out the type of the parameter.
                    assertSameAsOnTheMaster(2, master, new Client(flags, false, rows, prepare(QUERY_WITH_PARAMETER),
                            FORWARD_QUERIES, execute(0, INT_PARAMETER), execute(0, "00 00 06 00 00 00")));
                }
            }
        }
    }

    @Test
    public void testAReadOnlyCursor() throws Exception {
        for (String connector : new String[] {"8.2.0", "9.5.0"}) {
            for (int flags : new int[] {DEPRECATE_EOF, 0}) {
                // The cursor of an empty result stays open until the client fetches from it.
                for (byte[][] rows : new byte[][][] {BINARY_ROWS, null}) {
                    Client client = new Client(flags, false, rows, prepare(QUERY_WITH_PARAMETER), FORWARD_QUERIES,
                            execute(1, INT_PARAMETER), fetch(), fetch());
                    client.connector = connector;
                    assertSameAsOnTheMaster(1, MasterRelease.CURRENT, client);
                }
            }
        }
    }

    @Test
    public void testAReadOnlyCursorThatTheMasterDoesNotKnow() throws Exception {
        for (MasterRelease master : new MasterRelease[] {
                MasterRelease.V4_1, MasterRelease.V4_0, MasterRelease.V3_1}) {
            for (byte[][] rows : new byte[][][] {BINARY_ROWS, null}) {
                // The rows come at once, as without a cursor.
                List<String> expected = lastAnswer(run(new Client(DEPRECATE_EOF, false, rows,
                        prepare(QUERY_WITH_PARAMETER), execute(0, INT_PARAMETER))));
                Client client = new Client(DEPRECATE_EOF, false, rows,
                        prepare(QUERY_WITH_PARAMETER), FORWARD_QUERIES, execute(1, INT_PARAMETER));
                client.connector = "9.5.0";
                Assertions.assertEquals(expected, lastAnswer(runOnAFollower(master, client)), client + ", " + master);
                // The drivers before 9.5.0 read the end of the column definitions first.
                expected.add(2, "fe 00 00 00 00 00 00 00");
                client.connector = "8.2.0";
                Assertions.assertEquals(expected, lastAnswer(runOnAFollower(master, client)), client + ", " + master);
            }
        }
    }

    // The master prepares the statement again for each execution, and may not be able to.
    @Test
    public void testAnExecutionThatTheMasterCannotPrepare() throws Exception {
        createTable("create table dropped (k int) duplicate key(k) distributed by hash(k) buckets 1"
                + " properties('replication_num' = '1')");
        List<List<RecordedPacket>> answers = runOnAFollower(MasterRelease.CURRENT,
                new Client(DEPRECATE_EOF, false, null, prepare("select k from dropped"), FORWARD_QUERIES,
                        query("drop table dropped"), execute(0, ""), query(THE_NEXT_REQUEST)));
        Assertions.assertEquals(1, answers.get(3).size());
        byte[] error = answers.get(3).get(0).getPayload();
        // An ERR packet with the code 1105, then the SQL state and the message.
        Assertions.assertEquals("ff 51 04", HEX.formatHex(error, 0, 3));
        Assertions.assertEquals("#HY000Unexpected exception: Prepare failed when proxy execute",
                new String(error, 3, error.length - 3, StandardCharsets.UTF_8));
        Assertions.assertEquals(lastAnswer(run(new Client(DEPRECATE_EOF, false, null, query(THE_NEXT_REQUEST)))),
                lastAnswer(answers));
    }

    private static List<String> lastAnswer(List<List<RecordedPacket>> answers) {
        return answers.get(answers.size() - 1).stream().map(MysqlForwardingTest::hex).collect(Collectors.toList());
    }

    private static String hex(RecordedPacket packet) {
        return HEX.formatHex(packet.getPayload());
    }

    private void assertSameAsOnTheMaster(int forwarded, boolean forwardQueries, String request) throws Exception {
        for (int flags : new int[] {MULTI_STATEMENTS | DEPRECATE_EOF, MULTI_STATEMENTS, DEPRECATE_EOF, 0}) {
            // The request after it is a query, so it is forwarded too when queries are.
            assertSameAsOnTheMaster(forwarded + (forwardQueries ? 1 : 0), MasterRelease.CURRENT,
                    new Client(flags, forwardQueries, null, query(request), query(THE_NEXT_REQUEST)));
        }
    }

    private void assertSameAsOnTheMaster(int forwarded, MasterRelease master, Client client) throws Exception {
        List<List<RecordedPacket>> expected = run(client);
        forwardedStatements = 0;
        List<List<RecordedPacket>> actual = runOnAFollower(master, client);
        for (int i = 0; i < expected.size(); i++) {
            Assertions.assertEquals(MysqlPacketText.renderPackets(expected.get(i), MysqlPacketText.Fidelity.BYTES),
                    MysqlPacketText.renderPackets(actual.get(i), MysqlPacketText.Fidelity.BYTES),
                    "request " + i + " of " + client + ", " + master);
        }
        Assertions.assertEquals(forwarded, forwardedStatements, client + ", " + master);
        if (client.rows != null) {
            List<String> packets = actual.stream().flatMap(List::stream).map(MysqlForwardingTest::hex)
                    .collect(Collectors.toList());
            for (byte[] row : client.rows) {
                Assertions.assertTrue(packets.contains(HEX.formatHex(row)), client + " got no rows of the backend");
            }
        }
    }

    // The packets that the client gets for each of its requests.
    private List<List<RecordedPacket>> run(Client client) throws Exception {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        MysqlProtocolAdapter protocol = new MysqlProtocolAdapter(channel);
        ConnectContext ctx = new ConnectContext(protocol);
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setRemoteIP("127.0.0.1");
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setDatabase(DB_NAME);
        ctx.setStatementContext(new StatementContext());
        MysqlCapability capability = new MysqlCapability(
                MysqlCapability.DEFAULT_CAPABILITY.getFlags() & ~(MULTI_STATEMENTS | DEPRECATE_EOF) | client.flags);
        protocol.setCapability(capability);
        if (capability.isDeprecatedEOF()) {
            channel.setClientDeprecatedEOF();
        }
        if (capability.isClientMultiStatements()) {
            channel.setClientMultiStatements();
        }
        channel.getSerializer().setCapability(capability);
        if (client.connector != null) {
            ctx.setConnectAttributes(
                    Map.of("_client_name", "MySQL Connector/J", "_client_version", client.connector));
        }
        ctx.getSessionVariable().forceForwardAllQueries = client.forwardQueries;
        // The table is empty. Without this no query of it would reach the backend.
        ctx.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        ctx.setThreadLocalInfo();
        DefaultPBackendServiceImpl.returnRows(client.rows);
        try {
            MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);
            List<List<RecordedPacket>> answers = new ArrayList<>();
            for (byte[] request : client.requests) {
                channel.clearOutbound();
                channel.queueRequest(request);
                processor.processOnce();
                answers.add(List.copyOf(channel.getOutbound()));
            }
            return answers;
        } finally {
            DefaultPBackendServiceImpl.returnRows(null);
            connectContext.setThreadLocalInfo();
        }
    }

    private List<List<RecordedPacket>> runOnAFollower(MasterRelease release, Client client) throws Exception {
        Env env = Env.getCurrentEnv();
        AtomicBoolean canRead = Deencapsulation.getField(env, "canRead");
        boolean originalCanRead = canRead.get();
        FrontendNodeType originalFeType = env.getFeType();
        GenericPool<FrontendService.Client> originalPool = ClientPool.frontendPool;
        FrontendService.Client master = Mockito.mock(FrontendService.Client.class);
        Mockito.when(master.forward(Mockito.any()))
                .thenAnswer(rpc -> serveOnTheMaster(release, rpc.getArgument(0)));
        GenericPool<FrontendService.Client> pool = Mockito.mock(GenericPool.class);
        Mockito.when(pool.borrowObject(Mockito.any(), Mockito.anyInt())).thenReturn(master);
        ClientPool.frontendPool = pool;
        Deencapsulation.setField(env, "feType", FrontendNodeType.FOLLOWER);
        canRead.set(true);
        try {
            return run(client);
        } finally {
            canRead.set(originalCanRead);
            Deencapsulation.setField(env, "feType", originalFeType);
            ClientPool.frontendPool = originalPool;
        }
    }

    private TMasterOpResult serveOnTheMaster(MasterRelease release, TMasterOpRequest request) throws Exception {
        forwardedStatements++;
        TMasterOpRequest received = new TMasterOpRequest();
        new TDeserializer().deserialize(received, new TSerializer().serialize(request));
        // Thrift skips the fields that the receiver does not know.
        if (release != MasterRelease.CURRENT) {
            received.unsetEmptyCursorSupported();
        }
        if (release == MasterRelease.V4_0 || release == MasterRelease.V3_1) {
            received.unsetMysqlCapability();
            received.unsetCursorFetchRequested();
        }
        if (release == MasterRelease.V3_1) {
            received.unsetClientDeprecatedEOF();
        }
        Env env = Env.getCurrentEnv();
        Deencapsulation.setField(env, "feType", FrontendNodeType.MASTER);
        try {
            // On a thread of its own: this one belongs to the connection of the client.
            TMasterOpResult result = CompletableFuture.supplyAsync(() -> {
                try {
                    return new FrontendServiceImpl(ExecuteEnv.getInstance()).forward(received);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).get();
            if (release == MasterRelease.V4_0 || release == MasterRelease.V3_1) {
                result.unsetClientDeprecatedEofApplied();
            }
            // There is one journal, so nothing to wait for.
            return result.setMaxJournalId(env.getReplayedJournalId());
        } finally {
            Deencapsulation.setField(env, "feType", FrontendNodeType.FOLLOWER);
        }
    }

    private static byte[] query(String sql) {
        return ("\u0003" + sql).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] prepare(String sql) {
        return ("\u0016" + sql).getBytes(StandardCharsets.UTF_8);
    }

    // The first statement that the connection has prepared, run once. The parameters are the rest of the packet.
    private static byte[] execute(int cursor, String parameters) {
        byte[] bytes = HEX.parseHex(parameters);
        return ByteBuffer.allocate(10 + bytes.length).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte) 0x17).putInt(Integer.MIN_VALUE).put((byte) cursor).putInt(1).put(bytes).array();
    }

    // At most ten rows of the cursor of that statement.
    private static byte[] fetch() {
        return ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte) 0x1C).putInt(Integer.MIN_VALUE).putInt(10).array();
    }

    private static class Client {
        private final int flags;
        private final boolean forwardQueries;
        private final byte[][] rows;
        private final byte[][] requests;
        // the version of MySQL Connector/J, null for another client
        private String connector;

        // rows is what a backend returns for each of its queries, null for none
        private Client(int flags, boolean forwardQueries, byte[][] rows, byte[]... requests) {
            this.flags = flags;
            this.forwardQueries = forwardQueries;
            this.rows = rows;
            this.requests = requests;
        }

        @Override
        public String toString() {
            StringBuilder sent = new StringBuilder();
            for (byte[] request : requests) {
                sent.append(new String(request, 1, request.length - 1, StandardCharsets.ISO_8859_1)).append(" | ");
            }
            return sent + "with CLIENT_MULTI_STATEMENTS=" + ((flags & MULTI_STATEMENTS) != 0)
                    + " CLIENT_DEPRECATE_EOF=" + ((flags & DEPRECATE_EOF) != 0)
                    + ", rows " + (rows == null ? 0 : rows.length) + ", Connector/J " + connector;
        }
    }
}
