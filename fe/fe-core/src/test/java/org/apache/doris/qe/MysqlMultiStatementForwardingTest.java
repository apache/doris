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
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.protocol.ProtocolGolden;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A request of several statements, sent to a frontend that is not the master. That frontend runs the request: it
 * forwards to the master, one by one, the statements that it may not run itself, and decides after each statement
 * whether the request goes on. The client must not notice, so it has to get the packets that the master sends to a
 * client of its own. What those are is recorded by {@link org.apache.doris.qe.protocol.MysqlPacketGoldenTest}.
 *
 * <p>The frontend of this test plays both parts. The RPC to the master is replaced by a call of the method that
 * serves it there.
 */
public class MysqlMultiStatementForwardingTest extends TestWithFeService {
    private static final String DB_NAME = "multi_statement_forwarding_db";
    private static final int MULTI_STATEMENTS = MysqlCapability.Flag.CLIENT_MULTI_STATEMENTS.getFlagBit();
    private static final int DEPRECATE_EOF = MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();

    private int forwardedStatements;

    @Override
    protected void runBeforeAll() throws Exception {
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

    private void assertSameAsOnTheMaster(int forwarded, boolean forwardQueries, String request) throws Exception {
        for (int flags : new int[] {MULTI_STATEMENTS | DEPRECATE_EOF, MULTI_STATEMENTS, DEPRECATE_EOF, 0}) {
            String client = request + " with CLIENT_MULTI_STATEMENTS=" + ((flags & MULTI_STATEMENTS) != 0)
                    + " CLIENT_DEPRECATE_EOF=" + ((flags & DEPRECATE_EOF) != 0);
            String expected = run(flags, forwardQueries, request);
            forwardedStatements = 0;
            Assertions.assertEquals(expected, runOnAFollower(flags, forwardQueries, request), client);
            // The request after it is a query, so it is forwarded too when queries are.
            Assertions.assertEquals(forwarded + (forwardQueries ? 1 : 0), forwardedStatements, client);
        }
    }

    // The packets that a client gets for the request and for the one after it on the same connection.
    private String run(int flags, boolean forwardQueries, String request) throws Exception {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setRemoteIP("127.0.0.1");
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setDatabase(DB_NAME);
        ctx.setStatementContext(new StatementContext());
        ctx.setCapability(new MysqlCapability(
                MysqlCapability.DEFAULT_CAPABILITY.getFlags() & ~(MULTI_STATEMENTS | DEPRECATE_EOF) | flags));
        if (ctx.getCapability().isDeprecatedEOF()) {
            channel.setClientDeprecatedEOF();
        }
        if (ctx.getCapability().isClientMultiStatements()) {
            channel.setClientMultiStatements();
        }
        channel.getSerializer().setCapability(ctx.getCapability());
        ctx.getSessionVariable().forceForwardAllQueries = forwardQueries;
        ctx.setThreadLocalInfo();
        try {
            MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);
            StringBuilder packets = new StringBuilder();
            for (String sql : new String[] {request, "select 'the next request'"}) {
                channel.clearOutbound();
                channel.queueRequest(("\u0003" + sql).getBytes(StandardCharsets.UTF_8));
                processor.processOnce();
                packets.append(sql).append('\n').append(ProtocolGolden.renderPackets(channel.getOutbound(),
                        ProtocolGolden.Fidelity.BYTES));
            }
            return packets.toString();
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    private String runOnAFollower(int flags, boolean forwardQueries, String request) throws Exception {
        Env env = Env.getCurrentEnv();
        AtomicBoolean canRead = Deencapsulation.getField(env, "canRead");
        boolean originalCanRead = canRead.get();
        FrontendNodeType originalFeType = env.getFeType();
        GenericPool<FrontendService.Client> originalPool = ClientPool.frontendPool;
        FrontendService.Client master = Mockito.mock(FrontendService.Client.class);
        Mockito.when(master.forward(Mockito.any())).thenAnswer(rpc -> serveOnTheMaster(rpc.getArgument(0)));
        GenericPool<FrontendService.Client> pool = Mockito.mock(GenericPool.class);
        Mockito.when(pool.borrowObject(Mockito.any(), Mockito.anyInt())).thenReturn(master);
        ClientPool.frontendPool = pool;
        Deencapsulation.setField(env, "feType", FrontendNodeType.FOLLOWER);
        canRead.set(true);
        try {
            return run(flags, forwardQueries, request);
        } finally {
            canRead.set(originalCanRead);
            Deencapsulation.setField(env, "feType", originalFeType);
            ClientPool.frontendPool = originalPool;
        }
    }

    private TMasterOpResult serveOnTheMaster(TMasterOpRequest request) throws Exception {
        forwardedStatements++;
        TMasterOpRequest received = new TMasterOpRequest();
        new TDeserializer().deserialize(received, new TSerializer().serialize(request));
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
            // There is one journal, so nothing to wait for.
            return result.setMaxJournalId(env.getReplayedJournalId());
        } finally {
            Deencapsulation.setField(env, "feType", FrontendNodeType.FOLLOWER);
        }
    }
}
