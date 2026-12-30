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

package org.apache.doris.mysql.protocol;

import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.mysql.DummyMysqlChannel;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlClientProtocol;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlServerStatusFlag;
import org.apache.doris.mysql.ProxyMysqlChannel;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.qe.MysqlConnectProcessor;
import org.apache.doris.qe.PreparedStatementContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.protocol.BackendResult;
import org.apache.doris.qe.protocol.BackendResultTestSupport;
import org.apache.doris.qe.protocol.FakeFlightProtocolAdapter;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.qe.protocol.ResultDelivery;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TResultSinkType;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.util.Collections;

/**
 * A MySQL connection, a proxy context on the master and an internal context are all a
 * ConnectContext bound to a MysqlProtocolAdapter; the channel tells them apart.
 */
public class MysqlProtocolAdapterTest {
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
    }

    @Test
    public void testInternalContextIsAMysqlContextWithoutAClient() {
        ConnectContext ctx = new ConnectContext();

        Assertions.assertEquals(ConnectType.MYSQL, ctx.getConnectType());
        Assertions.assertEquals(TResultSinkType.MYSQL_PROTOCOL, ctx.getResultSinkType());
        Assertions.assertTrue(ctx.getMysqlChannel() instanceof DummyMysqlChannel);
        Assertions.assertSame(ctx.getMysqlChannel(), MysqlProtocolAdapter.of(ctx).getChannel());
        Assertions.assertEquals(MysqlCapability.DEFAULT_CAPABILITY, ctx.getServerCapability());
        Assertions.assertFalse(ctx.isProxy());

        // What only an Arrow Flight SQL session has is absent, not stubbed.
        Assertions.assertNull(ctx.getProtocolAdapter().sessionKey());
        // And such a session has no MySQL side.
        ConnectContext flight = new ConnectContext(new FakeFlightProtocolAdapter("test-peer-identity"));
        Assertions.assertThrows(IllegalStateException.class, () -> MysqlProtocolAdapter.of(flight));
    }

    @Test
    public void testProxyContextCollectsThePacketsOfTheForwardedStatement() throws Exception {
        ConnectContext ctx = MysqlClientProtocol.newForwardReplay("session-1").getConnectContext();
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);

        Assertions.assertEquals(ConnectType.MYSQL, ctx.getConnectType());
        Assertions.assertTrue(ctx.isProxy());
        Assertions.assertEquals("session-1", ctx.getSessionId());
        Assertions.assertTrue(ctx.getMysqlChannel() instanceof ProxyMysqlChannel);

        // What the forwarded statement sends is kept, in order, for the frontend the client is
        // connected to.
        Assertions.assertTrue(protocol.proxyResultPackets().isEmpty());
        ByteBuffer first = ByteBuffer.wrap(new byte[] {1});
        ByteBuffer second = ByteBuffer.wrap(new byte[] {2, 3});
        ctx.getResultSender().sendRow(first);
        ctx.getResultSender().sendRow(second);
        Assertions.assertEquals(Lists.newArrayList(first, second), protocol.proxyResultPackets());

        // A failed attempt of the forwarded query may be retried: nothing reached the client, and
        // what the attempt wrote is dropped when the next one resets the channel, so the client
        // gets the packets of one attempt only.
        Assertions.assertTrue(protocol.canRetryQuery(ctx));
        ctx.getResultSender().reset();
        Assertions.assertTrue(protocol.proxyResultPackets().isEmpty());
        ByteBuffer retried = ByteBuffer.wrap(new byte[] {4});
        ctx.getResultSender().sendRow(retried);
        Assertions.assertEquals(Lists.newArrayList(retried), protocol.proxyResultPackets());
    }

    @Test
    public void testConnectionRegistersItsTraceIdInThePool() {
        ConnectScheduler scheduler = new ConnectScheduler(10, 10);
        ConnectContext ctx = new ConnectContext();
        ctx.setConnectScheduler(scheduler);
        ctx.setTraceId("trace-1");
        TUniqueId queryId = new TUniqueId(1, 2);

        ctx.setQueryId(queryId);

        Assertions.assertEquals(DebugUtil.printId(queryId), scheduler.getConnectPoolMgr().getQueryIdByTraceId("trace-1"));
        Assertions.assertEquals(DebugUtil.printId(queryId), scheduler.getQueryIdByTraceId("trace-1"));
    }

    @Test
    public void testCursorTerminatorFollowsTheExecuteFlagAndTheClient() {
        ConnectContext ctx = new ConnectContext();
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);
        ctx.setConnectAttributes(ImmutableMap.of("_client_name", "MySQL Connector/J", "_client_version", "8.2.0"));

        // An older FE cannot handle FETCH. Preserve its legacy framing during an upgrade.
        protocol.restoreFromForwardRequest(ctx, new TMasterOpRequest());
        // Only a COM_STMT_EXECUTE that asked for a cursor ...
        Assertions.assertFalse(protocol.clientConsumesCursorMetadataTerminator(ctx));
        ctx.setCursorFetchRequested(true);
        Assertions.assertTrue(ctx.isCursorFetchRequested());
        Assertions.assertTrue(protocol.clientConsumesCursorMetadataTerminator(ctx));
        // ... from a Connector/J release that swallows the terminator.
        ctx.setConnectAttributes(ImmutableMap.of("_client_name", "MySQL Connector/J", "_client_version", "9.5.0"));
        Assertions.assertFalse(protocol.clientConsumesCursorMetadataTerminator(ctx));

        // The flag belongs to the statement: it is gone once the statement is over.
        ctx.clear();
        Assertions.assertFalse(ctx.isCursorFetchRequested());
    }

    @Test
    public void testEmptyCursorOpeningAndForwardedCursorState() throws Exception {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        channel.setClientDeprecatedEOF();
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);
        ctx.setCursorFetchRequested(true);
        ctx.getState().setEof();
        PreparedStatementContext prepared = new PreparedStatementContext(
                null, ctx, new StatementContext(), "7");
        protocol.beginPreparedExecute(prepared);
        protocol.finishCommand(ctx, null);
        Assertions.assertTrue(prepared.isEmptyCursorOpen());
        Assertions.assertEquals(MysqlServerStatusFlag.SERVER_STATUS_CURSOR_EXISTS,
                ctx.getState().serverStatus & MysqlServerStatusFlag.SERVER_STATUS_CURSOR_EXISTS);

        // A row, including a binary NULL row, means this is an ordinary result, not an empty cursor.
        protocol.beforeStatement(ctx);
        ctx.getState().reset();
        ctx.getState().setEof();
        protocol.beginPreparedExecute(prepared);
        ctx.getResultSender().sendRow(ByteBuffer.wrap(new byte[] {0, 4}));
        protocol.finishCommand(ctx, null);
        Assertions.assertFalse(prepared.isEmptyCursorOpen());

        // The master sends CURSOR_EXISTS in its final packet; retain it on the client-facing FE.
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.hasForwardedToMaster()).thenReturn(true);
        Mockito.when(executor.getForwardResult()).thenReturn(new TMasterOpResult().setPacket(
                new byte[] {(byte) 0xFE, 0, 0, 0x40, 0, 0, 0, 0}));
        protocol.finishCommand(ctx, executor);
        Assertions.assertTrue(prepared.isEmptyCursorOpen());
        protocol.beginPreparedExecute(prepared);
        Assertions.assertFalse(prepared.isEmptyCursorOpen());
    }

    @Test
    public void testClientAddressComesFromTheChannel() {
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(channel.getRemoteHostPortString()).thenReturn("10.0.0.1:3306");
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));

        // The Host column of SHOW PROCESSLIST and client_ip in the audit log.
        Assertions.assertEquals("10.0.0.1:3306", ctx.getRemoteHostPortString());
        Assertions.assertEquals("10.0.0.1:3306", ctx.getClientIP());
    }

    @Test
    public void testIntermediateResponseOfAMultiStatementRequest() throws Exception {
        // The client did not negotiate CLIENT_MULTI_STATEMENTS: the intermediate statements are
        // marked but nothing is sent, so only the last result reaches the client.
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        ctx.getState().setOk();

        Assertions.assertTrue(protocol.finishStatement(ctx, executor, 0, 2));
        Assertions.assertNotEquals(0, ctx.getState().serverStatus & MysqlServerStatusFlag.SERVER_MORE_RESULTS_EXISTS);
        Assertions.assertTrue(channel.getOutbound().isEmpty());

        // The last statement is answered by finishCommand, not here.
        ctx.getState().reset();
        ctx.getState().setOk();
        Assertions.assertTrue(protocol.finishStatement(ctx, executor, 1, 2));
        Assertions.assertEquals(0, ctx.getState().serverStatus & MysqlServerStatusFlag.SERVER_MORE_RESULTS_EXISTS);
        Assertions.assertTrue(channel.getOutbound().isEmpty());

        // With CLIENT_MULTI_STATEMENTS every intermediate response is sent and flushed right away ...
        channel.setClientMultiStatements();
        ctx.getState().reset();
        ctx.getState().setOk();
        Assertions.assertTrue(protocol.finishStatement(ctx, executor, 0, 2));
        Assertions.assertEquals(1, channel.getOutbound().size());
        Assertions.assertTrue(channel.getOutbound().get(0).isFlushed());
        // OK packet, status flags carry SERVER_MORE_RESULTS_EXISTS
        byte[] ok = channel.getOutbound().get(0).getPayload();
        Assertions.assertEquals(0x00, ok[0]);
        Assertions.assertNotEquals(0, MysqlProto.readInt2(ByteBuffer.wrap(ok, 3, 2))
                & MysqlServerStatusFlag.SERVER_MORE_RESULTS_EXISTS);

        // ... except after an error, whose response ends the request.
        channel.clearOutbound();
        ctx.getState().reset();
        ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "boom");
        Assertions.assertTrue(protocol.finishStatement(ctx, executor, 0, 2));
        Assertions.assertTrue(channel.getOutbound().isEmpty());
    }

    @Test
    public void testResponsePacketFollowsTheStateAndTheEofCapability() {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);

        // A command that needs no response.
        ctx.getState().setNoop();
        Assertions.assertNull(protocol.responsePacket(ctx));

        // The end of a result set is an EOF packet ...
        ctx.getState().setEof();
        ByteBuffer eof = protocol.responsePacket(ctx);
        Assertions.assertEquals(0xFE, Byte.toUnsignedInt(eof.get(0)));
        Assertions.assertEquals(5, eof.remaining());

        // ... unless the client deprecated it, then it is an OK packet with the 0xFE header.
        channel.setClientDeprecatedEOF();
        ByteBuffer resultSetEnd = protocol.responsePacket(ctx);
        Assertions.assertEquals(0xFE, Byte.toUnsignedInt(resultSetEnd.get(0)));
        Assertions.assertTrue(resultSetEnd.remaining() > 5);
    }

    @Test
    public void testAMysqlConnectionCanTakeEveryKindOfResult() {
        ConnectContext ctx = new ConnectContext();
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);

        Assertions.assertTrue(protocol.supportsSqlCacheReplay());
        Assertions.assertTrue(protocol.canReplayForwardedQueryResult());
        Assertions.assertTrue(protocol.supportsFeSideResult());
        Assertions.assertTrue(protocol.supportsShortCircuitPointQuery());
        // The result always comes through this frontend; one left on the backends has no way to the client.
        Assertions.assertEquals(ResultDelivery.RELAYED, protocol.resultDelivery());
        BackendResult onBackends = BackendResultTestSupport.resultIn(Collections.emptyList(), Collections.emptyList());
        IllegalStateException refused = Assertions.assertThrows(IllegalStateException.class,
                () -> protocol.acceptBackendResult(ctx, onBackends));
        Assertions.assertEquals("a MYSQL connection cannot pull a result from the backends", refused.getMessage());

        // The FE-side path is taken for a query, not for COM_STMT_EXECUTE.
        Assertions.assertTrue(ctx.supportHandleByFe());
        ctx.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        Assertions.assertFalse(ctx.supportHandleByFe());
    }

    @Test
    public void testOnlyAMysqlConnectionAnswersARequestToPrepareAStatement() throws Exception {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        ctx.getProtocolAdapter().onPrepared(ctx, 7, Collections.singletonList("p"), Collections.emptyList());
        // statement id 7, no columns, one parameter
        Assertions.assertArrayEquals(new byte[] {0, 7, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1},
                channel.getOutbound().get(0).getPayload());

        ConnectContext flight = new ConnectContext(new FakeFlightProtocolAdapter("test-peer-identity"));
        IllegalStateException refused = Assertions.assertThrows(IllegalStateException.class, () -> flight
                .getProtocolAdapter().onPrepared(flight, 7, Collections.emptyList(), Collections.emptyList()));
        Assertions.assertEquals("a ARROW_FLIGHT_SQL connection cannot answer a request to prepare a statement",
                refused.getMessage());
    }

    @Test
    public void testAStatementStartsFromAnEmptyChannelAndARetryNeedsOne() throws Exception {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);

        // What a statement wrote but never flushed is dropped when the next statement starts:
        // that is how a request delivers only its last statement's result to a client without
        // CLIENT_MULTI_STATEMENTS.
        channel.sendOnePacket(ByteBuffer.wrap(new byte[] {1}));
        Assertions.assertEquals(1, channel.getOutbound().size());
        protocol.beforeStatement(ctx);
        Assertions.assertTrue(channel.getOutbound().isEmpty());

        // A failed query may be retried while none of its packets reached the client ...
        channel.sendOnePacket(ByteBuffer.wrap(new byte[] {2}));
        Assertions.assertTrue(protocol.canRetryQuery(ctx));
        // ... and not once one was flushed to the socket.
        channel.flush();
        Assertions.assertFalse(protocol.canRetryQuery(ctx));
        // The next statement starts afresh; what went out stays out.
        protocol.beforeStatement(ctx);
        Assertions.assertTrue(protocol.canRetryQuery(ctx));
        Assertions.assertEquals(1, channel.getOutbound().size());
    }

    @Test
    public void testHttpContextForwardsWithoutMysqlCapabilities() {
        // HTTP controllers create an internal context without a MySQL handshake.
        ConnectContext ctx = new ConnectContext();
        Assertions.assertNull(ctx.getCapability());
        TMasterOpRequest request = new TMasterOpRequest();

        ctx.getProtocolAdapter().fillForwardRequest(ctx, request);

        Assertions.assertFalse(request.isSetMysqlCapability());
        Assertions.assertFalse(request.isSetClientDeprecatedEOF());
        Assertions.assertFalse(request.isSetPrepareExecuteBuffer());
        Assertions.assertFalse(request.isSetCursorFetchRequested());

        // The master can execute the request using its default proxy capabilities.
        ConnectContext proxy = MysqlClientProtocol.newForwardReplay("http-session").getConnectContext();
        MysqlProtocolAdapter.of(proxy).restoreFromForwardRequest(proxy, request);
        Assertions.assertNotNull(proxy.getCapability());
        Assertions.assertFalse(proxy.getCapability().isDeprecatedEOF());
    }

    @Test
    public void testForwardRequestCarriesWhatTheMasterNeedsToAnswerTheClient() {
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);
        int flags = MysqlCapability.DEFAULT_CAPABILITY.getFlags()
                & ~MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();
        ctx.setCapability(new MysqlCapability(flags));

        // A COM_QUERY: the negotiated capabilities, nothing about a prepared statement.
        TMasterOpRequest request = new TMasterOpRequest();
        protocol.fillForwardRequest(ctx, request);
        Assertions.assertEquals(flags, request.getMysqlCapability());
        Assertions.assertFalse(request.isClientDeprecatedEOF());
        Assertions.assertFalse(request.isSetPrepareExecuteBuffer());
        Assertions.assertFalse(request.isSetCursorFetchRequested());

        // A COM_STMT_EXECUTE from a client that deprecated EOF: the execute packet and the cursor
        // flag travel too.
        flags |= MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();
        ctx.setCapability(new MysqlCapability(flags));
        Mockito.when(channel.clientDeprecatedEOF()).thenReturn(true);
        ctx.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        ctx.setPrepareExecuteBuffer(ByteBuffer.wrap(new byte[] {7, 0, 0, 0}));
        ctx.setCursorFetchRequested(true);
        request = new TMasterOpRequest();
        protocol.fillForwardRequest(ctx, request);
        Assertions.assertTrue(request.isClientDeprecatedEOF());
        Assertions.assertEquals(flags, request.getMysqlCapability());
        Assertions.assertArrayEquals(new byte[] {7, 0, 0, 0}, request.getPrepareExecuteBuffer());
        Assertions.assertTrue(request.isCursorFetchRequested());
        Assertions.assertTrue(request.isEmptyCursorSupported());

        // The master's proxy context takes them over.
        ConnectContext proxy = MysqlClientProtocol.newForwardReplay("session-1").getConnectContext();
        MysqlProtocolAdapter.of(proxy).restoreFromForwardRequest(proxy, request);
        Assertions.assertEquals(flags, proxy.getCapability().getFlags());
        Assertions.assertTrue(proxy.getCapability().isDeprecatedEOF());
        Assertions.assertTrue(proxy.getMysqlChannel().clientDeprecatedEOF());
        Assertions.assertTrue(proxy.isCursorFetchRequested());
    }

    @Test
    public void testConnectionLifecycleGoesThroughTheChannel() throws Exception {
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        MysqlConnectProcessor processor = Mockito.mock(MysqlConnectProcessor.class);
        MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(ctx);

        protocol.startAcceptQuery(ctx, processor);
        protocol.suspendAcceptQuery();
        protocol.resumeAcceptQuery();
        protocol.stopAcceptQuery();
        ctx.cleanup();

        InOrder inOrder = Mockito.inOrder(channel);
        inOrder.verify(channel).startAcceptQuery(ctx, processor);
        inOrder.verify(channel).suspendAcceptQuery();
        inOrder.verify(channel).resumeAcceptQuery();
        inOrder.verify(channel).stopAcceptQuery();
        inOrder.verify(channel).close();
    }
}
