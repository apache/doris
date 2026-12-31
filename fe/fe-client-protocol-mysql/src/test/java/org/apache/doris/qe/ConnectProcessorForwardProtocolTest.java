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

import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.protocol.MysqlConnectProcessor;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.mysql.protocol.MysqlResponsePackets;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.qe.protocol.RecordingMysqlChannel.RecordedPacket;
import org.apache.doris.thrift.TMasterOpResult;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;

public class ConnectProcessorForwardProtocolTest {
    @Test
    public void testOldMasterSuccessfulEofDoesNotBecomeError() throws Exception {
        TestContext context = new TestContext();
        byte[] packet = {(byte) 0xFE, 0, 0, 2, 0, 3, 0, 0};
        StmtExecutor executor = forwardedExecutor(new TMasterOpResult().setPacket(packet));
        Mockito.when(executor.getProxyStatusCode()).thenReturn(1105);

        new TestProcessor(context, executor).finalizeCommand();

        assertSent(context, packet);
    }

    @Test
    public void testOldMasterDmlPreservesCompleteOk() throws Exception {
        TestContext context = new TestContext();
        QueryState state = new QueryState();
        state.setOk(7, 3, "label=load_1,txnId=123,status=VISIBLE");
        state.serverStatus = 2;
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        MysqlResponsePackets.of(state).writeTo(serializer);
        byte[] packet = serializer.toArray();

        new TestProcessor(context, forwardedExecutor(new TMasterOpResult().setPacket(packet))).finalizeCommand();

        assertSent(context, packet);
    }

    @Test
    public void testRemoteErrorsRemainUnchanged() throws Exception {
        TestContext context = new TestContext();
        byte[] packet = {(byte) 0xFF, 1};
        StmtExecutor executor = forwardedExecutor(new TMasterOpResult().setPacket(packet));
        Mockito.when(executor.getProxyStatusCode()).thenReturn(1064);

        new TestProcessor(context, executor).finalizeCommand();

        assertSent(context, packet);
    }

    @Test
    public void testNewMasterPacketsRemainUnchanged() throws Exception {
        TMasterOpResult result = resultOfAQuery();
        result.setClientDeprecatedEofApplied(true);
        assertSentAsReturned(new TestContext(), result);
    }

    @Test
    public void testLegacyEofClientDoesNotRequireConfirmation() throws Exception {
        assertSentAsReturned(new TestContext(false), resultOfAQuery());
    }

    // One column, its definition, an EOF, one row, and the EOF that ends the result.
    private static TMasterOpResult resultOfAQuery() {
        byte[] eof = {(byte) 0xFE, 0, 0, 2, 0};
        return new TMasterOpResult().setPacket(eof).setQueryResultBufList(Lists.newArrayList(
                ByteBuffer.wrap(new byte[] {1}), ByteBuffer.wrap(new byte[] {3, 'd', 'e', 'f'}),
                ByteBuffer.wrap(eof), ByteBuffer.wrap(new byte[] {1, '7'})));
    }

    // With this cursor and driver, a result that is adapted to the client gets one more packet.
    private static void assertSentAsReturned(TestContext context, TMasterOpResult result) throws IOException {
        MysqlProtocolAdapter.of(context).setCursorFetchRequested(true);
        context.setConnectAttributes(Map.of("_client_name", "MySQL Connector/J", "_client_version", "8.2.0"));

        new TestProcessor(context, forwardedExecutor(result)).finalizeCommand();

        assertSent(context, new byte[] {1}, new byte[] {3, 'd', 'e', 'f'}, new byte[] {(byte) 0xFE, 0, 0, 2, 0},
                new byte[] {1, '7'}, new byte[] {(byte) 0xFE, 0, 0, 2, 0});
    }

    private static void assertSent(TestContext context, byte[]... packets) {
        Assertions.assertArrayEquals(packets,
                context.channel.getOutbound().stream().map(RecordedPacket::getPayload).toArray(byte[][]::new));
    }

    private static StmtExecutor forwardedExecutor(TMasterOpResult result) {
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.hasForwardedToMaster()).thenReturn(true);
        Mockito.when(executor.getProxyStatusCode()).thenReturn(0);
        Mockito.when(executor.getForwardResult()).thenReturn(result);
        return executor;
    }

    private static class TestProcessor extends MysqlConnectProcessor {
        private TestProcessor(ConnectContext context, StmtExecutor executor) {
            super(context);
            this.executor = executor;
        }
    }

    private static class TestContext extends ConnectContext {
        private final RecordingChannel channel;

        private TestContext() {
            this(true);
        }

        private TestContext(boolean clientDeprecatedEof) {
            this(new RecordingChannel(clientDeprecatedEof));
        }

        private TestContext(RecordingChannel channel) {
            super(new MysqlProtocolAdapter(channel));
            this.channel = channel;
        }
    }

    private static class RecordingChannel extends RecordingMysqlChannel {
        private RecordingChannel(boolean clientDeprecatedEof) {
            int flags = MysqlCapability.Flag.CLIENT_PROTOCOL_41.getFlagBit();
            if (clientDeprecatedEof) {
                flags |= MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();
            }
            serializer = MysqlSerializer.newInstance(new MysqlCapability(flags));
            if (clientDeprecatedEof) {
                setClientDeprecatedEOF();
            }
        }
    }
}
